use crate::{
    FileId,
    protocol::{ChunkHeader, Metadata},
};
use quinn::{RecvStream, SendStream};
use std::collections::HashMap;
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
    file_id: FileId,
    data: &[u8],
) -> anyhow::Result<()> {
    stream.write_u64(file_id as u64).await?;
    stream.write_all(data).await?;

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
    small_files: &HashMap<FileId, Metadata>,
) -> Result<(Metadata, Vec<u8>), anyhow::Error> {
    let raw_id = stream.read_u64().await?;
    let file_id =
        usize::try_from(raw_id).map_err(|_| anyhow::anyhow!("Invalid small file_id: {raw_id}"))?;
    let metadata = small_files
        .get(&file_id)
        .ok_or_else(|| anyhow::anyhow!("Unknown small file_id: {file_id}"))?
        .clone();

    let data_len = usize::try_from(metadata.size)
        .map_err(|_| anyhow::anyhow!("Small file is too large: {}", metadata.size))?;
    let mut data = vec![0u8; data_len];
    stream.read_exact(&mut data).await?;

    Ok((metadata, data))
}
