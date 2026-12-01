mod connection_manager;
mod recv;
mod send;
pub use recv::Receiver;
pub use recv::ReceiverDaemon;
pub use send::SendType;
pub use send::Sender;

use crate::protocol::TransferError;

pub fn is_connection_error(e: &anyhow::Error) -> bool {
    for cause in e.chain() {
        if let Some(we) = cause.downcast_ref::<quinn::WriteError>()
            && let quinn::WriteError::ConnectionLost(ce) = we
            && is_quinn_connection_error(ce)
        {
            return true;
        }
        if let Some(re) = cause.downcast_ref::<quinn::ReadError>()
            && let quinn::ReadError::ConnectionLost(ce) = re
            && is_quinn_connection_error(ce)
        {
            return true;
        }
        if let Some(ree) = cause.downcast_ref::<quinn::ReadExactError>()
            && let quinn::ReadExactError::ReadError(quinn::ReadError::ConnectionLost(ce)) = ree
            && is_quinn_connection_error(ce)
        {
            return true;
        }
        if let Some(rtee) = cause.downcast_ref::<quinn::ReadToEndError>()
            && let quinn::ReadToEndError::Read(quinn::ReadError::ConnectionLost(ce)) = rtee
            && is_quinn_connection_error(ce)
        {
            return true;
        }
        if let Some(ce) = cause.downcast_ref::<quinn::ConnectionError>()
            && is_quinn_connection_error(ce)
        {
            return true;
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
            return true;
        }
    }
    false
}

fn is_quinn_connection_error(e: &quinn::ConnectionError) -> bool {
    match e {
        quinn::ConnectionError::TimedOut
        | quinn::ConnectionError::Reset
        | quinn::ConnectionError::TransportError(_)
        | quinn::ConnectionError::LocallyClosed
        | quinn::ConnectionError::ConnectionClosed(_) => true,
        quinn::ConnectionError::ApplicationClosed(app_close) => {
            let code = u64::from(app_close.error_code) as u32;
            let error = TransferError::from_code(code).unwrap_or(TransferError::ConnectionLoss);
            !matches!(error, TransferError::Cancelled | TransferError::Rejected)
        }
        _ => false,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn connection_error_detects_read_errors() {
        let err: anyhow::Error =
            quinn::ReadError::ConnectionLost(quinn::ConnectionError::Reset).into();
        assert!(is_connection_error(&err));

        let err: anyhow::Error = quinn::ReadExactError::ReadError(
            quinn::ReadError::ConnectionLost(quinn::ConnectionError::TimedOut),
        )
        .into();
        assert!(is_connection_error(&err));

        let err: anyhow::Error = quinn::ReadToEndError::Read(quinn::ReadError::ConnectionLost(
            quinn::ConnectionError::Reset,
        ))
        .into();
        assert!(is_connection_error(&err));

        let err: anyhow::Error = std::io::Error::from(std::io::ErrorKind::TimedOut).into();
        assert!(is_connection_error(&err));

        let non_conn: anyhow::Error = quinn::ReadExactError::FinishedEarly(10).into();
        assert!(!is_connection_error(&non_conn));
    }
}
