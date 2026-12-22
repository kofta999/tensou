use crate::protocol::TransferError;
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

fn transfer_error_from_application_close(app_close: &quinn::ApplicationClose) -> TransferError {
    let code = u64::from(app_close.error_code) as u32;
    TransferError::from_code(code).unwrap_or(TransferError::ConnectionLoss)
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

pub fn classify_transfer_error(err: &anyhow::Error) -> TransferError {
    for cause in err.chain() {
        // Preserve already-typed transfer errors.
        if let Some(te) = cause.downcast_ref::<TransferError>() {
            return te.clone();
        }

        if let Some(ce) = as_quinn_connection_error(cause) {
            match ce {
                quinn::ConnectionError::ApplicationClosed(app_close) => {
                    return transfer_error_from_application_close(app_close);
                }
                quinn::ConnectionError::TimedOut
                | quinn::ConnectionError::Reset
                | quinn::ConnectionError::TransportError(_)
                | quinn::ConnectionError::LocallyClosed
                | quinn::ConnectionError::ConnectionClosed(_) => {
                    return TransferError::ConnectionLoss;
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
            return TransferError::ConnectionLoss;
        }
    }

    TransferError::Other(err.to_string())
}

pub async fn resolve_transfer_failure(
    connection: &quinn::Connection,
    err: &anyhow::Error,
    grace: Duration,
) -> TransferError {
    let fallback = classify_transfer_error(err);

    // Only transport failures need the peer's close frame to refine the reason.
    // For local errors (disk full, etc.), close immediately so the peer learns why.
    if !matches!(fallback, TransferError::ConnectionLoss) {
        connection.close(fallback.to_code().into(), b"");
        return fallback;
    }

    match tokio::time::timeout(grace, connection.closed()).await {
        Ok(closed) => match closed {
            quinn::ConnectionError::ApplicationClosed(app_close) => {
                transfer_error_from_application_close(&app_close)
            }
            _ => TransferError::ConnectionLoss,
        },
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

    fn classified(code: u32) -> TransferError {
        classify_transfer_error(&anyhow::Error::from(
            quinn::ConnectionError::ApplicationClosed(application_closed(code)),
        ))
    }

    #[test]
    fn application_close_codes_map_to_transfer_errors() {
        let cases = [
            (0, TransferError::ConnectionLoss),
            (1, TransferError::Cancelled),
            (2, TransferError::ConnectionLoss),
            (3, TransferError::Rejected),
            (4, TransferError::Other("Transfer failed".to_string())),
            (5, TransferError::DiskFull),
            (99, TransferError::ConnectionLoss),
        ];

        for (code, expected) in cases {
            assert_eq!(classified(code), expected, "close code {code}");
        }
    }

    #[test]
    fn wrapped_application_close_codes_are_preserved() {
        let err: anyhow::Error = quinn::ReadError::ConnectionLost(
            quinn::ConnectionError::ApplicationClosed(application_closed(1)),
        )
        .into();
        assert_eq!(classify_transfer_error(&err), TransferError::Cancelled);

        let err: anyhow::Error =
            quinn::ReadExactError::ReadError(quinn::ReadError::ConnectionLost(
                quinn::ConnectionError::ApplicationClosed(application_closed(3)),
            ))
            .into();
        assert_eq!(classify_transfer_error(&err), TransferError::Rejected);

        let err: anyhow::Error = quinn::ReadToEndError::Read(quinn::ReadError::ConnectionLost(
            quinn::ConnectionError::ApplicationClosed(application_closed(5)),
        ))
        .into();
        assert_eq!(classify_transfer_error(&err), TransferError::DiskFull);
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
