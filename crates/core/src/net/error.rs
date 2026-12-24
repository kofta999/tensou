use crate::protocol::{TransferError, TransferState};
use std::time::Duration;

fn as_quinn_connection_error<'a>(
    cause: &'a (dyn std::error::Error + 'static),
) -> Option<&'a quinn::ConnectionError> {
    if let Some(ce) = cause.downcast_ref::<quinn::ConnectionError>() {
        return Some(ce);
    }
    if let Some(we) = cause.downcast_ref::<quinn::WriteError>()
        && let quinn::WriteError::ConnectionLost(ce) = we
    {
        return Some(ce);
    }
    if let Some(re) = cause.downcast_ref::<quinn::ReadError>()
        && let quinn::ReadError::ConnectionLost(ce) = re
    {
        return Some(ce);
    }
    if let Some(ree) = cause.downcast_ref::<quinn::ReadExactError>()
        && let quinn::ReadExactError::ReadError(quinn::ReadError::ConnectionLost(ce)) = ree
    {
        return Some(ce);
    }
    if let Some(rtee) = cause.downcast_ref::<quinn::ReadToEndError>()
        && let quinn::ReadToEndError::Read(quinn::ReadError::ConnectionLost(ce)) = rtee
    {
        return Some(ce);
    }
    None
}

fn transfer_state_from_application_close(app_close: &quinn::ApplicationClose) -> TransferState {
    let code = u64::from(app_close.error_code) as u32;
    TransferState::from_code(code).unwrap_or(TransferState::Errored(TransferError::ConnectionLoss))
}

fn read_reset_code(cause: &(dyn std::error::Error + 'static)) -> Option<u32> {
    let code = if let Some(read_err) = cause.downcast_ref::<quinn::ReadError>() {
        match read_err {
            quinn::ReadError::Reset(code) => Some(*code),
            _ => None,
        }
    } else if let Some(read_exact_err) = cause.downcast_ref::<quinn::ReadExactError>() {
        match read_exact_err {
            quinn::ReadExactError::ReadError(quinn::ReadError::Reset(code)) => Some(*code),
            _ => None,
        }
    } else if let Some(read_to_end_err) = cause.downcast_ref::<quinn::ReadToEndError>() {
        match read_to_end_err {
            quinn::ReadToEndError::Read(quinn::ReadError::Reset(code)) => Some(*code),
            _ => None,
        }
    } else {
        None
    };
    if let Some(code) = code {
        return Some(u64::from(code) as u32);
    }

    // `tokio`'s `AsyncReadExt` helpers surface Quinn errors as `io::Error`
    // wrapping the original error, and standard error sources do not expose
    // that inner error to `anyhow`'s chain walker.
    if let Some(io_err) = cause.downcast_ref::<std::io::Error>()
        && let Some(inner) = io_err.get_ref()
        && let Some(code) = read_reset_code(inner)
    {
        return Some(code);
    }
    cause.source().and_then(read_reset_code)
}

fn transfer_state_from_reset_code(code: u32) -> TransferState {
    match TransferState::from_code(code) {
        // A reset stream never represents a successful transfer.
        Some(TransferState::Completed) | None => {
            TransferState::Errored(TransferError::ConnectionLoss)
        }
        Some(state) => state,
    }
}

/// Preserves the peer's interruption reason (for example `Paused` or
/// `Cancelled`) when a stream was explicitly reset, while still treating
/// truncated or otherwise broken streams as connection loss.
pub(crate) fn interrupted_stream_error(
    err: anyhow::Error,
    context: impl Into<String>,
) -> anyhow::Error {
    let context = context.into();
    if err.chain().any(|cause| read_reset_code(cause).is_some()) {
        err.context(context)
    } else {
        anyhow::Error::new(TransferError::ConnectionLoss).context(context)
    }
}

/// Returns whether an error came from a chunk stream being truncated or
/// interrupted (for example the sender pausing mid-chunk), rather than from
/// corrupt or malformed data.
pub(crate) fn is_interrupted_stream_error(err: &anyhow::Error) -> bool {
    err.chain().any(|cause| {
        if let Some(io_err) = cause.downcast_ref::<std::io::Error>() {
            return matches!(
                io_err.kind(),
                std::io::ErrorKind::UnexpectedEof
                    | std::io::ErrorKind::ConnectionReset
                    | std::io::ErrorKind::ConnectionAborted
                    | std::io::ErrorKind::NotConnected
                    | std::io::ErrorKind::BrokenPipe
                    | std::io::ErrorKind::TimedOut
            );
        }
        if let Some(read_err) = cause.downcast_ref::<quinn::ReadError>() {
            return matches!(
                read_err,
                quinn::ReadError::Reset(_) | quinn::ReadError::ConnectionLost(_)
            );
        }
        if let Some(read_exact_err) = cause.downcast_ref::<quinn::ReadExactError>() {
            return match read_exact_err {
                quinn::ReadExactError::FinishedEarly(_) => true,
                quinn::ReadExactError::ReadError(read_err) => matches!(
                    read_err,
                    quinn::ReadError::Reset(_) | quinn::ReadError::ConnectionLost(_)
                ),
            };
        }
        if let Some(read_to_end_err) = cause.downcast_ref::<quinn::ReadToEndError>() {
            return matches!(
                read_to_end_err,
                quinn::ReadToEndError::Read(
                    quinn::ReadError::Reset(_) | quinn::ReadError::ConnectionLost(_)
                )
            );
        }
        false
    })
}

pub fn classify_transfer_state(err: &anyhow::Error) -> TransferState {
    for cause in err.chain() {
        // Preserve already-typed transfer errors.
        if let Some(te) = cause.downcast_ref::<TransferError>() {
            return TransferState::Errored(te.clone());
        }

        if let Some(reset_code) = read_reset_code(cause) {
            return transfer_state_from_reset_code(reset_code);
        }

        if let Some(ce) = as_quinn_connection_error(cause) {
            match ce {
                quinn::ConnectionError::ApplicationClosed(app_close) => {
                    return transfer_state_from_application_close(app_close);
                }
                quinn::ConnectionError::TimedOut
                | quinn::ConnectionError::Reset
                | quinn::ConnectionError::TransportError(_)
                | quinn::ConnectionError::LocallyClosed
                | quinn::ConnectionError::ConnectionClosed(_) => {
                    return TransferState::Errored(TransferError::ConnectionLoss);
                }
                // Preserve the old behavior for these: not classified as
                // a retryable connection loss.
                quinn::ConnectionError::VersionMismatch | quinn::ConnectionError::CidsExhausted => {
                }
            }
        }

        if let Some(io_err) = cause.downcast_ref::<std::io::Error>()
            && matches!(
                io_err.kind(),
                std::io::ErrorKind::ConnectionReset
                    | std::io::ErrorKind::ConnectionAborted
                    | std::io::ErrorKind::NotConnected
                    | std::io::ErrorKind::BrokenPipe
                    | std::io::ErrorKind::TimedOut
            )
        {
            return TransferState::Errored(TransferError::ConnectionLoss);
        }
    }

    TransferState::Errored(TransferError::Other(err.to_string()))
}

/// Legacy error-only classification, for callers that still only surface a
/// [`TransferError`]. Non-error states fall back to `ConnectionLoss`.
pub fn classify_transfer_error(err: &anyhow::Error) -> TransferError {
    match classify_transfer_state(err) {
        TransferState::Errored(error) => error,
        TransferState::Paused | TransferState::Completed => TransferError::ConnectionLoss,
    }
}

/// Resolves how a locally failed receive session ended, consulting the peer's
/// application close code when the failure itself was a transport loss.
pub async fn resolve_transfer_state(
    connection: &quinn::Connection,
    err: &anyhow::Error,
    grace: Duration,
) -> TransferState {
    // A peer reporting `Completed` while local processing failed is a protocol
    // inconsistency, not a success. Treat it like a connection interruption.
    let fallback = match classify_transfer_state(err) {
        TransferState::Completed => TransferState::Errored(TransferError::ConnectionLoss),
        state => state,
    };

    // Only transport failures need the peer's close frame to refine the reason.
    // For local errors (disk full, cancellation, etc.), close immediately so
    // the peer learns why.
    if !matches!(
        fallback,
        TransferState::Errored(TransferError::ConnectionLoss)
    ) {
        if matches!(fallback, TransferState::Errored(_)) {
            connection.close(fallback.to_code().into(), b"");
        }
        return fallback;
    }

    match tokio::time::timeout(grace, connection.closed()).await {
        Ok(quinn::ConnectionError::ApplicationClosed(app_close)) => {
            match TransferState::from_code(u64::from(app_close.error_code) as u32) {
                Some(TransferState::Paused) => TransferState::Paused,
                Some(TransferState::Errored(error)) => TransferState::Errored(error),
                Some(TransferState::Completed) | None => {
                    TransferState::Errored(TransferError::ConnectionLoss)
                }
            }
        }
        Ok(_) => TransferState::Errored(TransferError::ConnectionLoss),
        Err(_) => {
            connection.close(fallback.to_code().into(), b"");
            fallback
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io;

    fn application_closed(code: u32) -> quinn::ApplicationClose {
        quinn::ApplicationClose {
            error_code: quinn::VarInt::from_u32(code),
            reason: Default::default(),
        }
    }

    fn classified_state(code: u32) -> TransferState {
        classify_transfer_state(&anyhow::Error::from(
            quinn::ConnectionError::ApplicationClosed(application_closed(code)),
        ))
    }

    #[test]
    fn transfer_state_codes_round_trip() {
        let cases = [
            (TransferState::Completed, 0),
            (TransferState::Errored(TransferError::Cancelled), 1),
            (TransferState::Errored(TransferError::ConnectionLoss), 2),
            (TransferState::Errored(TransferError::Rejected), 3),
            (
                TransferState::Errored(TransferError::Other("Transfer failed".to_string())),
                4,
            ),
            (TransferState::Errored(TransferError::DiskFull), 5),
            (TransferState::Paused, 6),
        ];

        for (state, code) in cases {
            assert_eq!(state.to_code(), code, "{state:?}");
            assert_eq!(TransferState::from_code(code), Some(state));
        }
        assert_eq!(TransferState::from_code(99), None);
    }

    #[test]
    fn application_close_codes_map_to_transfer_states() {
        let cases = [
            (0, TransferState::Completed),
            (1, TransferState::Errored(TransferError::Cancelled)),
            (2, TransferState::Errored(TransferError::ConnectionLoss)),
            (3, TransferState::Errored(TransferError::Rejected)),
            (
                4,
                TransferState::Errored(TransferError::Other("Transfer failed".to_string())),
            ),
            (5, TransferState::Errored(TransferError::DiskFull)),
            (6, TransferState::Paused),
            (99, TransferState::Errored(TransferError::ConnectionLoss)),
        ];

        for (code, expected) in cases {
            assert_eq!(classified_state(code), expected, "close code {code}");
        }
    }

    #[test]
    fn application_close_codes_map_to_legacy_errors() {
        let error_for = |code| {
            classify_transfer_error(&anyhow::Error::from(
                quinn::ConnectionError::ApplicationClosed(application_closed(code)),
            ))
        };
        let cases = [
            (0, TransferError::ConnectionLoss),
            (1, TransferError::Cancelled),
            (2, TransferError::ConnectionLoss),
            (3, TransferError::Rejected),
            (4, TransferError::Other("Transfer failed".to_string())),
            (5, TransferError::DiskFull),
            (6, TransferError::ConnectionLoss),
            (99, TransferError::ConnectionLoss),
        ];

        for (code, expected) in cases {
            assert_eq!(error_for(code), expected, "close code {code}");
        }
    }

    #[test]
    fn wrapped_application_close_codes_are_preserved() {
        let err: anyhow::Error = quinn::ReadError::ConnectionLost(
            quinn::ConnectionError::ApplicationClosed(application_closed(1)),
        )
        .into();
        assert_eq!(
            classify_transfer_state(&err),
            TransferState::Errored(TransferError::Cancelled)
        );

        let err: anyhow::Error =
            quinn::ReadExactError::ReadError(quinn::ReadError::ConnectionLost(
                quinn::ConnectionError::ApplicationClosed(application_closed(3)),
            ))
            .into();
        assert_eq!(
            classify_transfer_state(&err),
            TransferState::Errored(TransferError::Rejected)
        );

        let err: anyhow::Error = quinn::ReadToEndError::Read(quinn::ReadError::ConnectionLost(
            quinn::ConnectionError::ApplicationClosed(application_closed(5)),
        ))
        .into();
        assert_eq!(
            classify_transfer_state(&err),
            TransferState::Errored(TransferError::DiskFull)
        );

        let err: anyhow::Error = quinn::ReadError::ConnectionLost(
            quinn::ConnectionError::ApplicationClosed(application_closed(6)),
        )
        .into();
        assert_eq!(classify_transfer_state(&err), TransferState::Paused);
    }

    #[test]
    fn quinn_connection_losses_map_to_connection_loss() {
        let errors: Vec<anyhow::Error> = vec![
            quinn::ConnectionError::Reset.into(),
            quinn::ConnectionError::TimedOut.into(),
            quinn::WriteError::ConnectionLost(quinn::ConnectionError::Reset).into(),
            quinn::ReadError::ConnectionLost(quinn::ConnectionError::Reset).into(),
            quinn::ReadExactError::ReadError(quinn::ReadError::ConnectionLost(
                quinn::ConnectionError::TimedOut,
            ))
            .into(),
            quinn::ReadToEndError::Read(quinn::ReadError::ConnectionLost(
                quinn::ConnectionError::Reset,
            ))
            .into(),
        ];

        for err in errors {
            assert_eq!(
                classify_transfer_error(&err),
                TransferError::ConnectionLoss,
                "{err:?}"
            );
        }
    }

    #[test]
    fn reset_stream_codes_map_to_transfer_states() {
        let reset = |code: u32| -> anyhow::Error {
            quinn::ReadError::Reset(quinn::VarInt::from_u32(code)).into()
        };

        assert_eq!(classify_transfer_state(&reset(6)), TransferState::Paused);
        assert_eq!(
            classify_transfer_state(&reset(1)),
            TransferState::Errored(TransferError::Cancelled)
        );
        assert_eq!(
            classify_transfer_state(&reset(5)),
            TransferState::Errored(TransferError::DiskFull)
        );
        // Code 0 is a successful connection close, not a valid stream reset reason.
        assert_eq!(
            classify_transfer_state(&reset(0)),
            TransferState::Errored(TransferError::ConnectionLoss)
        );
        assert_eq!(
            classify_transfer_state(&reset(99)),
            TransferState::Errored(TransferError::ConnectionLoss)
        );

        let wrapped_exact: anyhow::Error =
            quinn::ReadExactError::ReadError(quinn::ReadError::Reset(quinn::VarInt::from_u32(6)))
                .into();
        assert_eq!(
            classify_transfer_state(&wrapped_exact),
            TransferState::Paused
        );

        let wrapped_to_end: anyhow::Error =
            quinn::ReadToEndError::Read(quinn::ReadError::Reset(quinn::VarInt::from_u32(1))).into();
        assert_eq!(
            classify_transfer_state(&wrapped_to_end),
            TransferState::Errored(TransferError::Cancelled)
        );

        let io_wrapped: anyhow::Error = std::io::Error::new(
            std::io::ErrorKind::ConnectionReset,
            quinn::ReadError::Reset(quinn::VarInt::from_u32(6)),
        )
        .into();
        assert_eq!(classify_transfer_state(&io_wrapped), TransferState::Paused);

        let preserved = interrupted_stream_error(io_wrapped, "Small-file stream interrupted");
        assert_eq!(classify_transfer_state(&preserved), TransferState::Paused);

        let truncated: anyhow::Error =
            io::Error::new(io::ErrorKind::UnexpectedEof, "unexpected end of file").into();
        let normalized = interrupted_stream_error(truncated, "Small-file stream interrupted");
        assert_eq!(
            classify_transfer_state(&normalized),
            TransferState::Errored(TransferError::ConnectionLoss)
        );
    }

    #[test]
    fn interrupted_stream_errors_are_detected() {
        let truncated: anyhow::Error =
            io::Error::new(io::ErrorKind::UnexpectedEof, "unexpected end of file").into();
        assert!(is_interrupted_stream_error(&truncated));

        let reset: anyhow::Error = quinn::ReadError::Reset(quinn::VarInt::from_u32(0)).into();
        assert!(is_interrupted_stream_error(&reset));

        let finished_early: anyhow::Error = quinn::ReadExactError::FinishedEarly(3).into();
        assert!(is_interrupted_stream_error(&finished_early));

        let too_long: anyhow::Error = quinn::ReadToEndError::TooLong.into();
        assert!(!is_interrupted_stream_error(&too_long));
    }

    #[test]
    fn connection_io_error_kinds_map_to_connection_loss() {
        let kinds = [
            io::ErrorKind::ConnectionReset,
            io::ErrorKind::ConnectionAborted,
            io::ErrorKind::NotConnected,
            io::ErrorKind::BrokenPipe,
            io::ErrorKind::TimedOut,
        ];

        for kind in kinds {
            let err: anyhow::Error = io::Error::from(kind).into();
            assert_eq!(
                classify_transfer_error(&err),
                TransferError::ConnectionLoss,
                "{kind:?}"
            );
        }
    }

    #[test]
    fn non_connection_errors_preserve_their_message() {
        let err = anyhow::anyhow!("disk full");
        assert_eq!(
            classify_transfer_error(&err),
            TransferError::Other("disk full".to_string())
        );

        let err: anyhow::Error = quinn::ReadExactError::FinishedEarly(10).into();
        assert!(matches!(
            classify_transfer_error(&err),
            TransferError::Other(_)
        ));
    }

    #[test]
    fn typed_transfer_errors_are_preserved() {
        let err = anyhow::Error::new(TransferError::DiskFull);
        assert_eq!(classify_transfer_error(&err), TransferError::DiskFull);

        let err = anyhow::Error::new(TransferError::Other("custom failure".to_string()));
        assert_eq!(
            classify_transfer_error(&err),
            TransferError::Other("custom failure".to_string())
        );
    }
}
