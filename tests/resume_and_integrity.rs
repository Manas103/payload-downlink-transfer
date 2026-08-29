//! End-to-end integration tests: real TCP loopback connections between a
//! receiver task and the sender logic, real files on disk, real SQLite
//! manifest. No mocking of the network or filesystem layer.
use payload_downlink_transfer::{genfile, receiver, sender};
use std::net::TcpListener as StdTcpListener;
use tempfile::tempdir;
use tokio::net::TcpListener;

async fn spawn_receiver(data_dir: std::path::PathBuf) -> String {
    let std_listener = StdTcpListener::bind("127.0.0.1:0").unwrap();
    std_listener.set_nonblocking(true).unwrap();
    let addr = std_listener.local_addr().unwrap();
    let listener = TcpListener::from_std(std_listener).unwrap();
    tokio::spawn(async move {
        let _ = receiver::run_server_with_listener(listener, data_dir, None).await;
    });
    addr.to_string()
}

#[tokio::test]
async fn roundtrip_small_file_is_bit_identical() {
    let dir = tempdir().unwrap();
    let src = dir.path().join("payload.bin");
    genfile::generate(&src, 6 * 1024 * 1024 + 137, 7).unwrap(); // not a multiple of chunk size, on purpose

    let data_dir = dir.path().join("recv");
    let addr = spawn_receiver(data_dir.clone()).await;

    let outcome = sender::send_contact(sender::SendConfig {
        addr: &addr,
        file: &src,
        contact_id: "contact-test-1".to_string(),
        chunk_size: 1024 * 1024,
        drop_after_chunks: None,
        max_attempts: 3,
    })
    .await
    .unwrap();

    assert!(outcome.result.ok, "message: {}", outcome.result.message);
    assert_eq!(outcome.attempts, 1);
    assert_eq!(outcome.drops_injected, 0);

    let received = std::fs::read(data_dir.join("contact-test-1.partial")).unwrap();
    let original = std::fs::read(&src).unwrap();
    assert_eq!(received.len(), original.len(), "assembled object length differs");
    assert_eq!(received, original, "assembled object bytes differ from source");
}

#[tokio::test]
async fn resume_after_deliberate_drop_produces_byte_identical_object() {
    let dir = tempdir().unwrap();
    let src = dir.path().join("payload.bin");
    genfile::generate(&src, 12 * 1024 * 1024, 99).unwrap();

    let data_dir = dir.path().join("recv");
    let addr = spawn_receiver(data_dir.clone()).await;

    // 12 total chunks at 1 MiB; drop after 5 chunks of the first attempt.
    let outcome = sender::send_contact(sender::SendConfig {
        addr: &addr,
        file: &src,
        contact_id: "contact-drop-1".to_string(),
        chunk_size: 1024 * 1024,
        drop_after_chunks: Some(5),
        max_attempts: 5,
    })
    .await
    .unwrap();

    assert!(outcome.result.ok, "message: {}", outcome.result.message);
    assert_eq!(outcome.drops_injected, 1, "expected exactly one injected drop");
    assert_eq!(outcome.attempts, 2, "expected exactly one reconnect");

    let received = std::fs::read(data_dir.join("contact-drop-1.partial")).unwrap();
    let original = std::fs::read(&src).unwrap();
    assert_eq!(received.len(), original.len(), "no missing/extra bytes after resume");
    assert_eq!(received, original, "no corrupted/duplicated bytes after resume");
}

#[tokio::test]
async fn multiple_contacts_share_a_receiver_without_cross_contamination() {
    let dir = tempdir().unwrap();
    let data_dir = dir.path().join("recv");
    let addr = spawn_receiver(data_dir.clone()).await;

    let mut sources = Vec::new();
    for i in 0..3u64 {
        let src = dir.path().join(format!("payload-{i}.bin"));
        genfile::generate(&src, 2 * 1024 * 1024 + i * 4096, 1000 + i).unwrap();
        sources.push(src);
    }

    for (i, src) in sources.iter().enumerate() {
        let outcome = sender::send_contact(sender::SendConfig {
            addr: &addr,
            file: src,
            contact_id: format!("contact-multi-{i}"),
            chunk_size: 512 * 1024,
            drop_after_chunks: None,
            max_attempts: 3,
        })
        .await
        .unwrap();
        assert!(outcome.result.ok);
    }

    for (i, src) in sources.iter().enumerate() {
        let received = std::fs::read(data_dir.join(format!("contact-multi-{i}.partial"))).unwrap();
        let original = std::fs::read(src).unwrap();
        assert_eq!(received, original, "contact {i} got wrong bytes, cross-contamination?");
    }
}

#[tokio::test]
async fn corrupted_chunk_is_rejected_not_silently_accepted() {
    // Build a Hello + one deliberately-corrupted chunk by hand, talking the
    // protocol directly instead of going through `sender::send_contact`, so
    // we can flip a byte after the CRC is computed.
    use payload_downlink_transfer::protocol;
    use sha2::{Digest, Sha256};
    use tokio::io::AsyncWriteExt;
    use tokio::net::TcpStream;

    let dir = tempdir().unwrap();
    let data_dir = dir.path().join("recv");
    let addr = spawn_receiver(data_dir.clone()).await;

    let payload = vec![0xABu8; 1024];
    let mut hasher = Sha256::new();
    hasher.update(&payload);
    let file_sha256: [u8; 32] = hasher.finalize().into();

    let mut corrupted = payload.clone();
    corrupted[0] ^= 0xFF;

    let mut stream2 = TcpStream::connect(&addr).await.unwrap();
    protocol::write_hello(&mut stream2, &protocol::Hello {
        contact_id: "contact-corrupt-2".to_string(),
        file_size: payload.len() as u64,
        chunk_size: payload.len() as u32,
        total_chunks: 1,
        file_sha256,
    })
    .await
    .unwrap();
    let _resume2 = protocol::read_resume_info(&mut stream2).await.unwrap();
    // Manually craft a CHUNK frame whose CRC field does not match the payload.
    let mut header = [0u8; 17];
    header[0] = protocol::MSG_CHUNK;
    header[1..9].copy_from_slice(&0u64.to_be_bytes());
    header[9..13].copy_from_slice(&(corrupted.len() as u32).to_be_bytes());
    header[13..17].copy_from_slice(&0xDEADBEEFu32.to_be_bytes()); // wrong crc on purpose
    stream2.write_all(&header).await.unwrap();
    stream2.write_all(&corrupted).await.unwrap();
    stream2.flush().await.unwrap();

    // The receiver should close the connection rather than accept the
    // corrupted chunk; reading from our side should hit EOF/error, not a
    // success Result.
    let mut buf = [0u8; 1];
    use tokio::io::AsyncReadExt;
    let read_outcome = stream2.read(&mut buf).await;
    let closed_or_no_result = matches!(read_outcome, Ok(0)) || read_outcome.is_err();
    assert!(closed_or_no_result, "receiver should not silently accept a bad-CRC chunk");
}
