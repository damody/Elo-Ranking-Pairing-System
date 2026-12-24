//! What a careless caller of the C interface gets: error codes, never a crash.
use erps_client_ffi::*;
use std::{
    ffi::{c_char, CStr, CString},
    ptr::{null, null_mut},
    time::Duration,
};

/// Runs for the whole test process.
fn server() -> CString {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    drop(listener);
    std::thread::spawn(move || {
        let config = erps::ErpsConfig {
            allow_development_plaintext: true,
            ..Default::default()
        };
        tokio::runtime::Runtime::new()
            .unwrap()
            .block_on(erps::grpc::serve(addr, config, std::future::pending()))
            .unwrap();
    });
    for _ in 0..200 {
        if std::net::TcpStream::connect(addr).is_ok() {
            break;
        }
        std::thread::sleep(Duration::from_millis(10));
    }
    CString::new(format!("http://{addr}")).unwrap()
}
unsafe fn connect(endpoint: &CStr, name: &CStr) -> *mut ErpsClient {
    let mut client = null_mut();
    assert_eq!(
        erps_client_create(endpoint.as_ptr(), name.as_ptr(), &mut client),
        ERPS_OK
    );
    assert!(!client.is_null());
    client
}
unsafe fn error(client: *mut ErpsClient) -> String {
    CStr::from_ptr(erps_client_last_error(client))
        .to_str()
        .unwrap()
        .to_owned()
}
unsafe fn state(client: *mut ErpsClient) -> *mut ErpsEvent {
    let mut event = null_mut();
    assert_eq!(erps_client_get_state(client), ERPS_OK);
    assert_eq!(erps_client_poll(client, &mut event), ERPS_OK);
    assert_eq!(erps_event_kind(event), 5);
    event
}

#[test]
fn null_pointers_are_refused_everywhere() {
    unsafe {
        let none = null_mut::<ErpsClient>();
        let text = c"text".as_ptr();
        let mut buffer = [0 as c_char; 8];
        for code in [
            erps_client_create(null(), text, &mut null_mut()),
            erps_client_create(text, null(), &mut null_mut()),
            erps_client_create(text, text, null_mut()),
            erps_client_create_tls(text, text, null(), &mut null_mut()),
            erps_client_create_tls_with_ca(text, text, text, null(), &mut null_mut()),
            erps_client_shutdown(none),
            erps_client_start_events(none),
            erps_client_create_party(none, text),
            erps_client_create_invite(none, text, 1, 1, 1, buffer.as_mut_ptr(), 8),
            erps_client_join_party(none, text),
            erps_client_leave_party(none, text, 1),
            erps_client_kick_member(none, text, 1, text),
            erps_client_rename_party(none, text, 1, text),
            erps_client_enqueue(none, text, 1, 2, text),
            erps_client_enqueue_with(none, text, 1, 2, text, 0),
            erps_client_cancel_queue(none, text, 1),
            erps_client_get_state(none),
            erps_client_accept(none, text),
            erps_client_reject(none, text),
            erps_client_poll(none, &mut null_mut()),
            erps_client_poll(none, null_mut()),
        ] {
            assert_eq!(code, ERPS_INVALID_ARGUMENT);
        }
        erps_client_destroy(none);
        let event = null_mut::<ErpsEvent>();
        assert_eq!(erps_event_kind(event), 0);
        assert!(erps_event_endpoint(event).is_null());
        assert!(erps_event_team_player_id(event, 0, 0).is_null());
        assert_eq!(erps_event_team_bot_level(event, 0, 0), 0);
        erps_event_release(event);
    }
}

#[test]
fn an_unreachable_server_is_an_error_not_a_hang() {
    unsafe {
        let mut client = std::ptr::NonNull::dangling().as_ptr();
        let started = std::time::Instant::now();
        let code = erps_client_create(c"http://127.0.0.1:1".as_ptr(), c"a".as_ptr(), &mut client);
        assert_eq!(code, ERPS_RUNTIME_ERROR);
        assert!(client.is_null(), "no half-made client");
        assert!(started.elapsed() < Duration::from_secs(15));
        let code = erps_client_create(c"not a url".as_ptr(), c"a".as_ptr(), &mut client);
        assert_eq!(code, ERPS_RUNTIME_ERROR);
    }
}

#[test]
fn careless_calls_on_a_live_client() {
    let endpoint = server();
    unsafe {
        let client = connect(&endpoint, c"careless");
        let mut event = null_mut();
        assert_eq!(erps_client_poll(client, &mut event), ERPS_NO_EVENT);
        assert!(event.is_null());
        assert_eq!(erps_client_poll(client, null_mut()), ERPS_INVALID_ARGUMENT);
        // Text that is not UTF-8.
        assert_eq!(
            erps_client_create_party(client, c"\xff\xfe".as_ptr()),
            ERPS_INVALID_ARGUMENT
        );
        assert_eq!(erps_client_create_party(client, c"One".as_ptr()), ERPS_OK);
        assert_eq!(
            erps_client_create_party(client, c"Two".as_ptr()),
            ERPS_RUNTIME_ERROR
        );
        assert!(!error(client).is_empty());

        let first = state(client);
        let id = CStr::from_ptr(erps_event_party_id(first)).to_owned();
        let member = CStr::from_ptr(erps_event_entity_id(first)).to_owned();
        assert_eq!(erps_event_party_member_count(first), 1);
        assert_eq!(erps_event_party_member_rating_for_mode(first, 0, 2), 1000);
        // Indexes past the end.
        assert!(erps_event_party_member_id(first, 1).is_null());
        assert!(erps_event_party_member_id(first, usize::MAX).is_null());
        assert_eq!(erps_event_party_member_rating_for_mode(first, 0, 99), 0);
        assert!(erps_event_allowed_region(first, 0).is_null());
        let revision = {
            // The party's own number is in the party event; a wrong one is refused.
            assert_eq!(
                erps_client_rename_party(client, id.as_ptr(), 999, c"X".as_ptr()),
                ERPS_RUNTIME_ERROR
            );
            (0..10)
                .find(|revision| {
                    erps_client_rename_party(client, id.as_ptr(), *revision, c"X".as_ptr())
                        == ERPS_OK
                })
                .unwrap()
                + 1
        };
        erps_event_release(first);

        let mut small = [1 as c_char; 4];
        let invite = |buffer: *mut c_char, size| {
            erps_client_create_invite(client, id.as_ptr(), revision, 60, 1, buffer, size)
        };
        assert_eq!(invite(small.as_mut_ptr(), 4), ERPS_INVALID_ARGUMENT);
        assert_eq!(small, [0, 1, 1, 1], "nothing beyond the terminator");
        assert_eq!(invite(small.as_mut_ptr(), 0), ERPS_INVALID_ARGUMENT);
        assert_eq!(invite(null_mut(), 100), ERPS_INVALID_ARGUMENT);
        let mut large = [1 as c_char; 256];
        assert_eq!(invite(large.as_mut_ptr(), 256), ERPS_OK);
        assert!(!CStr::from_ptr(large.as_ptr()).is_empty());

        for (mode, region) in [(0, c"tw"), (4, c"tw"), (u32::MAX, c"tw")] {
            assert_eq!(
                erps_client_enqueue(client, id.as_ptr(), revision, mode, region.as_ptr()),
                ERPS_INVALID_ARGUMENT
            );
        }
        assert_eq!(
            erps_client_enqueue(client, id.as_ptr(), revision, 2, null()),
            ERPS_INVALID_ARGUMENT
        );
        assert_eq!(
            erps_client_kick_member(client, id.as_ptr(), revision, null()),
            ERPS_INVALID_ARGUMENT
        );
        assert_eq!(
            erps_client_kick_member(client, c"zzz".as_ptr(), revision, member.as_ptr()),
            ERPS_RUNTIME_ERROR
        );
        assert_eq!(erps_client_accept(client, null()), ERPS_INVALID_ARGUMENT);
        assert_eq!(
            erps_client_join_party(client, c"nonsense".as_ptr()),
            ERPS_RUNTIME_ERROR
        );

        assert_eq!(erps_client_start_events(client), ERPS_OK);
        assert_eq!(erps_client_start_events(client), ERPS_INVALID_ARGUMENT);
        // Events belong to the thread that polled first; commands may come from any thread.
        let address = client as usize;
        std::thread::spawn(move || {
            let client = address as *mut ErpsClient;
            let mut event = null_mut();
            assert_eq!(erps_client_poll(client, &mut event), ERPS_THREAD_MISUSE);
            assert_eq!(erps_client_get_state(client), ERPS_OK);
        })
        .join()
        .unwrap();
        // Nobody reads the events: the queue is full at some point, and says so.
        let mut last = ERPS_OK;
        for _ in 0..1100 {
            last = erps_client_get_state(client);
            if last != ERPS_OK {
                break;
            }
        }
        assert_eq!(last, ERPS_RUNTIME_ERROR);
        assert!(error(client).contains("full"));
        let mut drained = 0;
        while erps_client_poll(client, &mut event) == ERPS_OK {
            erps_event_release(event);
            drained += 1;
        }
        assert!(drained >= 1024);
        assert_eq!(erps_client_get_state(client), ERPS_OK, "usable again");

        assert_eq!(erps_client_shutdown(client), ERPS_OK);
        assert_eq!(erps_client_get_state(client), ERPS_RUNTIME_ERROR);
        // With events still waiting inside.
        erps_client_destroy(client);
    }
}

/// Commands from many threads at once, as a game with its own job system would do.
#[test]
fn commands_from_many_threads() {
    let endpoint = server();
    unsafe {
        let client = connect(&endpoint, c"busy");
        assert_eq!(erps_client_create_party(client, c"Busy".as_ptr()), ERPS_OK);
        let address = client as usize;
        let threads: Vec<_> = (0..8)
            .map(|_| {
                std::thread::spawn(move || {
                    let client = address as *mut ErpsClient;
                    for _ in 0..50 {
                        assert_eq!(erps_client_get_state(client), ERPS_OK);
                        assert_eq!(
                            erps_client_accept(client, c"nonsense".as_ptr()),
                            ERPS_RUNTIME_ERROR
                        );
                    }
                })
            })
            .collect();
        for thread in threads {
            thread.join().unwrap();
        }
        assert!(!error(client).is_empty());
        erps_client_destroy(client);
    }
}
