use super::*;
use std::io::{BufRead, BufReader, Write};
use std::net::{TcpListener, TcpStream};
use std::sync::atomic::AtomicU64;
use std::thread;

const MIB: u64 = 1024 * 1024;
const LENGTH: u64 = 128 * MIB;

fn exchange(mut socket: TcpStream) {
    let mut input = BufReader::new(socket.try_clone().unwrap());
    let mut line = String::new();
    input.read_line(&mut line).unwrap();
    let upload = line.contains("/up ");
    loop {
        line.clear();
        input.read_line(&mut line).unwrap();
        if line == "\r\n" {
            break;
        }
    }
    if upload {
        let _ = io::copy(&mut input.take(LENGTH), &mut io::sink());
        let _ = write!(
            socket,
            "HTTP/1.1 200 OK\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
        );
    } else {
        write!(
            socket,
            "HTTP/1.1 200 OK\r\nContent-Length: {LENGTH}\r\nConnection: close\r\n\r\n"
        )
        .unwrap();
        let _ = io::copy(&mut io::repeat(1).take(LENGTH), &mut socket);
    }
}

fn counters() -> [u64; 2] {
    [
        UP.state.lock().unwrap().total,
        DOWN.state.lock().unwrap().total,
    ]
}

fn wait_progress(base: [u64; 2], amount: u64) -> [u64; 2] {
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        let now = counters();
        if (0..2).all(|i| now[i] >= base[i] + amount) {
            return now;
        }
        assert!(Instant::now() < deadline, "transfer did not make progress");
        thread::sleep(Duration::from_millis(2));
    }
}

#[test]
#[ignore = "30-second shared upload and download rate measurement on loopback"]
fn two_transfers_per_direction_live_limit_and_pause() {
    configure(4096, 4096);
    let counts = [AtomicU64::new(0), AtomicU64::new(0)];
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    let flag = Arc::new(Cancellation::default());
    thread::scope(|scope| {
        let server = scope.spawn(|| {
            thread::scope(|s| {
                for socket in listener.incoming().take(4) {
                    s.spawn(|| exchange(socket.unwrap()));
                }
            });
        });
        let (done, outcomes) = std::sync::mpsc::channel();
        for upload in [true, false] {
            for _ in 0..2 {
                let done = done.clone();
                let flag = flag.clone();
                let counts = &counts;
                scope.spawn(move || {
                    bind(flag);
                    let mut file = tempfile::tempfile().unwrap();
                    if upload {
                        file.set_len(LENGTH).unwrap();
                    }
                    let url = format!("http://{addr}/{}", if upload { "up" } else { "down" });
                    let result = crate::proto::http::post_file(&url, &[], &mut file, true)
                        .map_err(|e| e.to_string())
                        .and_then(|r| {
                            io::copy(&mut download(r.into_body().into_reader()), &mut io::sink())
                                .map_err(|e| e.to_string())
                        });
                    counts[usize::from(!upload)].fetch_add(1, Ordering::Relaxed);
                    done.send((Instant::now(), result.is_err())).unwrap();
                });
            }
        }
        wait_progress([0; 2], MIB / 2);
        configure(1024, 1024);
        // Let the previously reserved buffers drain before starting measurement.
        thread::sleep(Duration::from_millis(300));
        let begin = Instant::now();
        let base = counters();
        thread::sleep(Duration::from_secs(30));
        let end = counters();
        let elapsed = begin.elapsed().as_secs_f64();
        let amounts = [end[0] - base[0], end[1] - base[1]];
        let budget = (elapsed * MIB as f64) as u64;
        for amount in amounts {
            assert!(
                amount <= budget + 65536 && amount > budget * 9 / 10,
                "rate outside budget: {amount}, {budget}"
            );
        }
        configure(0, 0);
        let resumed = Instant::now();
        let unlocked = wait_progress(end, 4 * MIB);
        let unlimited_s = resumed.elapsed().as_secs_f64();
        assert!(unlimited_s < 2.);
        let paused = Instant::now();
        flag.pause();
        let mut max_latency = Duration::ZERO;
        for _ in 0..4 {
            let (stop, failed) = outcomes.recv_timeout(Duration::from_secs(2)).unwrap();
            assert!(failed, "active transfer must stop at pause");
            max_latency = max_latency.max(stop.duration_since(paused));
        }
        assert!(counts.iter().all(|c| c.load(Ordering::Relaxed) == 2));
        server.join().unwrap();
        eprintln!("rate_window_s={elapsed:.3} upload_bytes={} download_bytes={} resumed_up_mib_s={:.2} resumed_down_mib_s={:.2} four_streams_pause_ms={:.1}",
            amounts[0], amounts[1], (unlocked[0] - end[0]) as f64 / MIB as f64 / unlimited_s,
            (unlocked[1] - end[1]) as f64 / MIB as f64 / unlimited_s, max_latency.as_secs_f64()*1000.);
    });
    configure(0, 0);
}

#[test]
#[ignore = "measure pause while the HTTP peer withholds response body"]
fn pause_while_peer_delays_body() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    let (started, ready) = std::sync::mpsc::channel();
    let flag = Arc::new(Cancellation::default());
    thread::scope(|scope| {
        let server = scope.spawn(|| {
            let (mut socket, _) = listener.accept().unwrap();
            let mut incoming = BufReader::new(socket.try_clone().unwrap());
            let mut line = String::new();
            while incoming.read_line(&mut line).unwrap() > 0 && !line.ends_with("\r\n\r\n") {}
            socket
                .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\na")
                .unwrap();
            thread::sleep(Duration::from_secs(3));
            let _ = socket.write_all(b"b");
        });
        let worker_flag = flag.clone();
        let worker = scope.spawn(move || {
            bind(worker_flag);
            let mut file = tempfile::tempfile().unwrap();
            let result =
                crate::proto::http::post_file(&format!("http://{addr}/down"), &[], &mut file, true)
                    .unwrap();
            let mut body = download(result.into_body().into_reader());
            let mut byte = [0; 1];
            body.read_exact(&mut byte).unwrap();
            started.send(()).unwrap();
            assert!(body.read_exact(&mut byte).is_err());
            Instant::now()
        });
        ready.recv_timeout(Duration::from_secs(2)).unwrap();
        thread::sleep(Duration::from_millis(100));
        let start = Instant::now();
        flag.pause();
        let elapsed = worker.join().unwrap().duration_since(start);
        server.join().unwrap();
        assert!(
            elapsed < Duration::from_secs(2),
            "waiting for socket data ignored pause"
        );
        eprintln!("stalled_peer_pause_ms={:.1}", elapsed.as_secs_f64() * 1000.);
    });
}

#[test]
fn metadata_probe_pause_interrupts_stalled_headers() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    let (started, ready) = std::sync::mpsc::channel();
    let flag = Arc::new(Cancellation::default());
    thread::scope(|scope| {
        scope.spawn(|| {
            let (socket, _) = listener.accept().unwrap();
            let mut incoming = BufReader::new(socket);
            let mut line = String::new();
            loop {
                line.clear();
                incoming.read_line(&mut line).unwrap();
                if line == "\r\n" {
                    break;
                }
            }
            started.send(()).unwrap();
            thread::sleep(Duration::from_secs(3));
        });
        let worker_flag = flag.clone();
        let worker = scope.spawn(move || {
            bind(worker_flag);
            crate::proto::http::request_with_limit(
                "GET",
                &format!("http://{addr}/sync/upload"),
                &[],
                None,
                Duration::from_secs(5),
                4096,
                true,
            )
            .err()
            .expect("paused metadata request");
            Instant::now()
        });
        ready.recv_timeout(Duration::from_secs(2)).unwrap();
        let start = Instant::now();
        flag.pause();
        let elapsed = worker.join().unwrap().duration_since(start);
        assert!(
            elapsed < Duration::from_secs(2),
            "metadata probes must respond to pause"
        );
    });
}
