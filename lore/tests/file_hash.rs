// SPDX-FileCopyrightText: 2026 Epic Games, Inc.
// SPDX-License-Identifier: MIT
#![allow(clippy::disallowed_methods)]

mod test_util;

#[cfg(test)]
mod tests {
    use std::io::Write;
    use std::path::Path;
    use std::path::PathBuf;
    use std::process::Command;
    use std::process::Stdio;
    use std::sync::Mutex;
    use std::sync::OnceLock;
    use std::sync::mpsc;
    use std::time::Duration;
    use std::time::Instant;

    use lore::file::LoreFileHashArgs;
    use lore::repository::LoreRepositoryCreateArgs;
    use lore_revision::event::LoreEvent;
    use lore_revision::interface::LoreArray;
    use lore_revision::interface::LoreEventCallbackConfig;
    use lore_revision::interface::LoreGlobalArgs;
    use lore_revision::interface::LoreString;
    use lore_storage::Hash;
    use rand::distr::Alphanumeric;
    use rand::distr::SampleString;
    use serial_test::serial;

    use super::test_util::TempDir;

    #[derive(Default)]
    struct Captured {
        file_hashes: Vec<(u64, Hash)>,
        complete_statuses: Vec<i32>,
        end_count: usize,
        order: Vec<&'static str>,
    }

    struct Sink {
        captured: Mutex<Captured>,
        done: Mutex<Option<mpsc::Sender<()>>>,
    }

    type FileHashFn =
        unsafe extern "C" fn(&LoreGlobalArgs, &LoreFileHashArgs, LoreEventCallbackConfig) -> i32;

    #[cfg(windows)]
    fn release_file_hash_function() -> Option<FileHashFn> {
        let dll = std::env::var_os("LORE_HASH_RELEASE_DLL")?;
        static FUNCTION: OnceLock<FileHashFn> = OnceLock::new();
        Some(*FUNCTION.get_or_init(|| {
            #[link(name = "kernel32")]
            unsafe extern "system" {
                fn LoadLibraryW(path: *const u16) -> isize;
                fn GetProcAddress(module: isize, name: *const u8) -> *const core::ffi::c_void;
            }

            let mut dll: Vec<u16> = dll.to_string_lossy().encode_utf16().collect();
            dll.push(0);
            let module = unsafe { LoadLibraryW(dll.as_ptr()) };
            assert_ne!(module, 0, "load release Lore DLL");
            let function = unsafe { GetProcAddress(module, c"lore_file_hash".as_ptr().cast()) };
            assert!(!function.is_null(), "resolve lore_file_hash");
            unsafe { std::mem::transmute::<*const core::ffi::c_void, FileHashFn>(function) }
        }))
    }

    #[cfg(not(windows))]
    fn release_file_hash_function() -> Option<FileHashFn> {
        None
    }

    unsafe extern "C" fn record_event(event: &LoreEvent, user_context: u64) {
        let sink = unsafe { &*(user_context as *const Sink) };
        let mut captured = sink.captured.lock().unwrap();
        match event {
            LoreEvent::FileHash(data) => {
                captured.file_hashes.push((data.size, data.hash));
                captured.order.push("file_hash");
            }
            LoreEvent::Complete(data) => {
                captured.complete_statuses.push(data.status);
                captured.order.push("complete");
            }
            LoreEvent::End(_) => {
                captured.end_count += 1;
                captured.order.push("end");
                drop(captured);
                if let Some(sender) = sink.done.lock().unwrap().take() {
                    let _ = sender.send(());
                }
            }
            _ => {}
        }
    }

    fn run_ffi_hash(globals: &LoreGlobalArgs, path: &std::path::Path) -> (i32, Captured) {
        let (done_tx, done_rx) = mpsc::channel();
        let sink: &'static Sink = Box::leak(Box::new(Sink {
            captured: Mutex::new(Captured::default()),
            done: Mutex::new(Some(done_tx)),
        }));
        let callback = LoreEventCallbackConfig {
            user_context: sink as *const Sink as u64,
            func: Some(record_event),
        };
        let args = LoreFileHashArgs {
            paths: LoreArray::from_vec(vec![LoreString::from(path)]),
        };

        let result = if let Some(function) = release_file_hash_function() {
            unsafe { function(globals, &args, callback) }
        } else {
            lore::interface::lore_file_hash(globals, &args, callback)
        };
        done_rx
            .recv_timeout(Duration::from_secs(10))
            .expect("FileHash callback stream must terminate with End");
        let captured = std::mem::take(&mut *sink.captured.lock().unwrap());
        (result, captured)
    }

    async fn create_repository(path: &std::path::Path) -> LoreGlobalArgs {
        let globals = LoreGlobalArgs {
            repository_path: path.into(),
            offline: 1,
            identity: "file-hash-test".into(),
            ..Default::default()
        };
        let name = Alphanumeric.sample_string(&mut rand::rng(), 16);
        let args = LoreRepositoryCreateArgs {
            repository_url: format!("lore://localhost/{name}").into(),
            id: LoreString::default(),
            description: LoreString::default(),
            use_shared_store: 0,
            shared_store_path: LoreString::default(),
        };
        assert_eq!(
            lore::repository::create(globals.clone(), args, None).await,
            0
        );
        globals
    }

    fn deterministic_bytes(size: usize, seed: u64) -> Vec<u8> {
        let mut state = seed;
        (0..size)
            .map(|_| {
                state ^= state << 13;
                state ^= state >> 7;
                state ^= state << 17;
                state as u8
            })
            .collect()
    }

    fn stress_expected_observations(repository: &Path) -> Vec<(u64, Hash)> {
        let fixtures = [
            Vec::new(),
            deterministic_bytes(1024, 0x3333),
            deterministic_bytes(3 * 1024 * 1024 + 19, 0x1111),
            deterministic_bytes(3 * 1024 * 1024 + 19, 0x2222),
            {
                let mut grown = deterministic_bytes(3 * 1024 * 1024 + 19, 0x1111);
                grown.extend_from_slice(&deterministic_bytes(1024, 0x3333));
                grown
            },
        ];

        fixtures
            .into_iter()
            .enumerate()
            .map(|(index, content)| {
                let path = repository.join(format!("hash-stress-expected-{index}.bin"));
                std::fs::write(&path, content).expect("write expected stress fixture");
                let observed = lore_revision::lore::runtime()
                    .block_on(lore_storage::file_hash::hash_file_observed(&path))
                    .expect("hash expected stress fixture");
                std::fs::remove_file(path).expect("remove expected stress fixture");
                (observed.size, observed.hash)
            })
            .collect()
    }

    fn assert_closed_success(captured: &Captured, expected_size: u64) {
        assert_eq!(captured.file_hashes.len(), 1);
        assert_eq!(captured.file_hashes[0].0, expected_size);
        assert_eq!(captured.complete_statuses, [0]);
        assert_eq!(captured.end_count, 1);
        let file_index = captured
            .order
            .iter()
            .position(|event| *event == "file_hash")
            .unwrap();
        let complete_index = captured
            .order
            .iter()
            .position(|event| *event == "complete")
            .unwrap();
        let end_index = captured
            .order
            .iter()
            .position(|event| *event == "end")
            .unwrap();
        assert!(file_index < complete_index && complete_index < end_index);
    }

    #[serial]
    #[test]
    fn synchronous_c_abi_emits_one_coherent_hash_then_complete_and_end() {
        let dir = TempDir::new("lore-file-hash-ffi-");
        let globals = lore_revision::lore::runtime().block_on(create_repository(dir.path()));
        let path = dir.path().join("asset.bin");
        let content = deterministic_bytes(4 * 1024 * 1024 + 73, 0xF11E);
        std::fs::write(&path, &content).expect("write stable asset");

        let (result, captured) = run_ffi_hash(&globals, &path);

        assert_eq!(result, 0);
        assert_closed_success(&captured, content.len() as u64);
        let expected = lore_revision::lore::runtime()
            .block_on(lore_storage::file_hash::hash_file_observed(&path))
            .expect("reference observed hash");
        assert_eq!(captured.file_hashes[0], (expected.size, expected.hash));
    }

    #[test]
    fn ffi_child_hash_stress() {
        let Some(repository) = std::env::var_os("LORE_HASH_STRESS_REPOSITORY") else {
            return;
        };
        let path = std::env::var_os("LORE_HASH_STRESS_PATH").expect("stress path");
        let repository = PathBuf::from(repository);
        let globals = LoreGlobalArgs {
            repository_path: repository.clone().into(),
            offline: 1,
            identity: "file-hash-stress".into(),
            ..Default::default()
        };
        let path = std::path::PathBuf::from(path);
        let expected_observations = std::env::var_os("LORE_HASH_STRESS_EXACT_OBSERVATIONS")
            .map(|_| stress_expected_observations(&repository));
        let mut successes = 0usize;
        let mut errors = 0usize;

        for _ in 0..40 {
            let (result, captured) = run_ffi_hash(&globals, &path);
            assert_eq!(captured.complete_statuses.len(), 1, "one Complete per call");
            assert_eq!(captured.end_count, 1, "one End per call");
            assert_eq!(captured.order.last(), Some(&"end"), "End is terminal");
            if result == 0 {
                assert_eq!(captured.complete_statuses, [0]);
                assert_eq!(captured.file_hashes.len(), 1, "one FileHash on success");
                if let Some(expected_observations) = &expected_observations {
                    assert!(
                        expected_observations.contains(&captured.file_hashes[0]),
                        "successful observation must be an exact installed file version"
                    );
                }
                assert_eq!(captured.order, ["file_hash", "complete", "end"]);
                successes += 1;
            } else {
                assert_ne!(captured.complete_statuses[0], 0);
                assert!(
                    captured.file_hashes.is_empty(),
                    "no partial FileHash on error"
                );
                errors += 1;
            }
        }

        println!("STRESS_OK successes={successes} errors={errors}");
    }

    #[serial]
    #[test]
    fn parent_child_replacement_truncation_growth_stress_is_closed() {
        let dir = TempDir::new("lore-file-hash-process-stress-");
        let _globals = lore_revision::lore::runtime().block_on(create_repository(dir.path()));
        let path = dir.path().join("asset.bin");
        let large = deterministic_bytes(3 * 1024 * 1024 + 19, 0x1111);
        let same_size = deterministic_bytes(large.len(), 0x2222);
        let small = deterministic_bytes(1024, 0x3333);
        std::fs::write(&path, &large).expect("write initial stress asset");

        let mut child = Command::new(std::env::current_exe().expect("current test executable"))
            .arg("--exact")
            .arg("tests::ffi_child_hash_stress")
            .arg("--nocapture")
            .env("LORE_HASH_STRESS_REPOSITORY", dir.path())
            .env("LORE_HASH_STRESS_PATH", &path)
            .env("LORE_HASH_STRESS_EXACT_OBSERVATIONS", "1")
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .expect("spawn hash stress child");
        let started = Instant::now();
        let mut iteration = 0usize;

        loop {
            if child.try_wait().expect("poll stress child").is_some() {
                break;
            }
            if started.elapsed() >= Duration::from_secs(30) {
                child.kill().expect("kill timed-out hash stress child");
                let _ = child.wait();
                panic!("hash stress child timeout");
            }
            let replacement = dir.path().join(format!("replacement-{iteration}.bin"));
            match iteration % 6 {
                0 => std::fs::write(&replacement, &large).expect("write large"),
                1 => {
                    std::fs::write(&replacement, &large).expect("write pre-truncate large");
                    std::fs::OpenOptions::new()
                        .write(true)
                        .open(&replacement)
                        .expect("open truncate target")
                        .set_len(0)
                        .expect("truncate empty");
                }
                2 => {
                    std::fs::write(&replacement, &large).expect("write pre-shrink large");
                    std::fs::write(&replacement, &small).expect("shrink to small");
                }
                3 => {
                    std::fs::write(&replacement, &small).expect("write pre-grow small");
                    std::fs::write(&replacement, &large).expect("grow to large");
                }
                4 => {
                    std::fs::write(&replacement, &large).expect("write same-size original");
                    std::fs::write(&replacement, &same_size).expect("same-size overwrite");
                }
                _ => {
                    std::fs::write(&replacement, &large).expect("write append base");
                    let mut writer = std::fs::OpenOptions::new()
                        .append(true)
                        .open(&replacement)
                        .expect("open grow target");
                    writer.write_all(&small).expect("grow target");
                }
            }
            let _ = std::fs::remove_file(&path);
            std::fs::rename(&replacement, &path).expect("install complete replacement");
            iteration += 1;
            std::thread::sleep(Duration::from_millis(1));
        }

        let output = child
            .wait_with_output()
            .expect("collect stress child output");
        let stdout = String::from_utf8_lossy(&output.stdout);
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(
            output.status.success(),
            "abnormal child exit {output:?}\n{stderr}"
        );
        assert!(
            stdout.contains("STRESS_OK"),
            "missing terminal evidence: {stdout}\n{stderr}"
        );
        assert!(!stdout.contains("panicked") && !stderr.contains("panicked"));
        assert!(iteration > 0, "parent performed no concurrent mutations");
    }

    #[serial]
    #[test]
    fn parent_child_in_place_mutation_stress_never_aborts_or_loses_terminal_evidence() {
        let dir = TempDir::new("lore-file-hash-in-place-process-stress-");
        let _globals = lore_revision::lore::runtime().block_on(create_repository(dir.path()));
        let path = dir.path().join("asset.bin");
        let large = deterministic_bytes(3 * 1024 * 1024 + 19, 0x4111);
        let same_size = deterministic_bytes(large.len(), 0x4222);
        let small = deterministic_bytes(1024, 0x4333);
        std::fs::write(&path, &large).expect("write initial stress asset");

        let mut child = Command::new(std::env::current_exe().expect("current test executable"))
            .arg("--exact")
            .arg("tests::ffi_child_hash_stress")
            .arg("--nocapture")
            .env("LORE_HASH_STRESS_REPOSITORY", dir.path())
            .env("LORE_HASH_STRESS_PATH", &path)
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .expect("spawn in-place hash stress child");
        let started = Instant::now();
        let mut iteration = 0usize;

        loop {
            if child.try_wait().expect("poll stress child").is_some() {
                break;
            }
            if started.elapsed() >= Duration::from_secs(30) {
                child.kill().expect("kill timed-out hash stress child");
                let _ = child.wait();
                panic!("in-place hash stress child timeout");
            }
            match iteration % 6 {
                0 => std::fs::write(&path, &large).expect("write large"),
                1 => {
                    std::fs::OpenOptions::new()
                        .write(true)
                        .open(&path)
                        .expect("open truncate target")
                        .set_len(0)
                        .expect("truncate empty");
                }
                2 => std::fs::write(&path, &small).expect("shrink to small"),
                3 => std::fs::write(&path, &large).expect("grow to large"),
                4 => std::fs::write(&path, &same_size).expect("same-size overwrite"),
                _ => {
                    let mut writer = std::fs::OpenOptions::new()
                        .append(true)
                        .create(true)
                        .open(&path)
                        .expect("open append target");
                    writer.write_all(&small).expect("append target");
                    let replacement = dir.path().join("in-place-replacement.bin");
                    std::fs::write(&replacement, &large).expect("write replacement");
                    let _ = std::fs::remove_file(&path);
                    std::fs::rename(&replacement, &path).expect("replace live path");
                }
            }
            iteration += 1;
            std::thread::sleep(Duration::from_millis(1));
        }

        let output = child
            .wait_with_output()
            .expect("collect in-place stress child output");
        let stdout = String::from_utf8_lossy(&output.stdout);
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(
            output.status.success(),
            "abnormal in-place child exit {output:?}\n{stderr}"
        );
        assert!(
            stdout.contains("STRESS_OK"),
            "missing terminal evidence: {stdout}\n{stderr}"
        );
        assert!(!stdout.contains("panicked") && !stderr.contains("panicked"));
        assert!(iteration > 0, "parent performed no concurrent mutations");
    }
}
