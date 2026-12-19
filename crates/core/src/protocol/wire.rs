use crate::protocol::{ChunkHeader, Metadata};
use crate::util::is_safe_relative_path;
use quinn::{RecvStream, SendStream};
use std::path::Path;
use tokio::io::{AsyncReadExt, AsyncWriteExt};

pub(crate) async fn send_large_file(
    stream: &mut SendStream,
    header: &ChunkHeader,
    buf: &[u8],
) -> anyhow::Result<()> {
    let header_bytes = rmp_serde::to_vec(&header)?;
    stream.write_u32(header_bytes.len() as u32).await?;
    stream.write_all(&header_bytes).await?;
    stream.write_all(buf).await?;
    stream.finish()?;
    Ok(())
}

pub(crate) async fn send_small_file(
    stream: &mut SendStream,
    metadata: &Metadata,
    data: &[u8],
) -> anyhow::Result<()> {
    let path_bytes = metadata.relative_path.as_bytes();
    let total_size = std::mem::size_of::<u64>() * 3 + path_bytes.len() + data.len();

    let mut buf = Vec::<u8>::with_capacity(total_size);
    buf.extend_from_slice(&(path_bytes.len() as u64).to_be_bytes());
    buf.extend_from_slice(path_bytes);
    buf.extend_from_slice(&metadata.modified.to_be_bytes());
    buf.extend_from_slice(&metadata.size.to_be_bytes());
    buf.extend_from_slice(data);

    stream.write_all(&buf).await?;

    Ok(())
}

pub(crate) async fn read_large_file(
    stream: &mut RecvStream,
) -> Result<(ChunkHeader, Vec<u8>), anyhow::Error> {
    let header_len = stream.read_u32().await?;
    let mut header_buf = vec![0u8; header_len as usize];
    stream.read_exact(&mut header_buf).await?;
    let header: ChunkHeader = rmp_serde::from_slice(&header_buf)?;

    let data_buf = stream.read_to_end(crate::transport().chunk_size).await?;

    Ok((header, data_buf))
}

pub(crate) async fn read_small_file<R: tokio::io::AsyncRead + Unpin>(
    stream: &mut R,
) -> Result<(String, u64, Vec<u8>), anyhow::Error> {
    let path_len = stream.read_u64().await? as usize;
    let mut path_buf = vec![0u8; path_len];
    stream.read_exact(&mut path_buf).await?;
    let relative_path = String::from_utf8(path_buf)?;

    if !is_safe_relative_path(Path::new(&relative_path)) {
        anyhow::bail!("Invalid path")
    }

    let modified = stream.read_u64().await?;

    let data_len = stream.read_u64().await? as usize;
    let mut data = vec![0u8; data_len];
    stream.read_exact(&mut data).await?;

    Ok((relative_path, modified, data))
}
