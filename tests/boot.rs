use std::sync::{Arc, Mutex};

use laravel::Application;
use laravel::axum::body::Body;
use laravel::config::Env;
use laravel::container::Container;
use laravel::context::Context;
use laravel::foundation::ServiceProvider;
use laravel::testing::MakesHttpRequests;
use tower::ServiceExt;

type Contexts = Arc<Mutex<Vec<Option<bool>>>>;

fn app(contexts: &Contexts) -> Application {
    let contexts = Arc::clone(contexts);

    Application::configure()
        .replace_env(Env::default())
        .with_routing(|routing, _| {
            routing.health("/up").routes(|route| {
                route.get("/", || async { "Home" });
            });
        })
        .booted(move |_| async move {
            contexts
                .lock()
                .unwrap()
                .push(Context::current().as_ref().map(Context::is_request));
            drop(laravel::task::spawn(async {}));
        })
        .create()
}

async fn first_request(app: Application, uri: &str) -> http::StatusCode {
    let request = http::Request::get(uri)
        .header("host", "localhost")
        .body(Body::empty())
        .unwrap();

    app.into_router().oneshot(request).await.unwrap().status()
}

#[tokio::test]
async fn boot_hooks_run_in_an_application_context_of_their_own_whatever_boots_first() {
    for trigger in ["a page", "a health check", "the test client", "boot"] {
        let contexts = Contexts::default();
        let app = app(&contexts);

        match trigger {
            "a page" => assert_eq!(first_request(app, "/").await, 200),
            "a health check" => assert_eq!(first_request(app, "/up").await, 200),
            "the test client" => {
                app.get("/").await.assert_ok();
            }
            _ => app.boot().await.unwrap(),
        }

        assert_eq!(*contexts.lock().unwrap(), [Some(false)], "booted by {trigger}");
    }
}

pub struct Mailer;

struct NeedsMailer;

impl ServiceProvider for NeedsMailer {
    async fn boot(&self, app: &Container) -> laravel::Result<()> {
        app.resolve::<Mailer>().await?;
        Ok(())
    }
}

#[tokio::test]
async fn failing_boot_hooks_are_named() {
    let app = Application::configure()
        .replace_env(Env::default())
        .with_providers(|providers| {
            providers.add(NeedsMailer);
        })
        .create();

    let error = app.boot().await.unwrap_err().to_string();

    assert!(
        error.starts_with("booting `core::boot::NeedsMailer` failed: there's no `core::boot::Mailer` service"),
        "{error}"
    );
}

#[tokio::test]
async fn boot_hooks_that_panic_are_named_with_where_they_panicked() {
    let app = Application::configure()
        .replace_env(Env::default())
        .booted(|_| async {
            if true {
                panic!("the mailer is missing");
            }
        })
        .create();

    let error = app.boot().await.unwrap_err().to_string();

    assert!(
        error.starts_with("booting the application failed: panic at tests/boot.rs:"),
        "{error}"
    );
    assert!(error.contains("the mailer is missing"), "{error}");
}

#[tokio::test]
async fn a_boot_that_stops_being_awaited_is_resumed() {
    let release = Arc::new(tokio::sync::Notify::new());
    let runs = Arc::new(Mutex::new(0));
    let app = Application::configure()
        .replace_env(Env::default())
        .booted({
            let (release, runs) = (Arc::clone(&release), Arc::clone(&runs));
            move |_| async move {
                *runs.lock().unwrap() += 1;
                release.notified().await;
            }
        })
        .create();

    let abandoned = tokio::time::timeout(std::time::Duration::from_millis(10), app.boot()).await;
    assert!(abandoned.is_err(), "the hook is still waiting");
    release.notify_one();

    app.boot().await.unwrap();
    assert_eq!(*runs.lock().unwrap(), 1);
}

#[test]
fn a_route_at_the_health_checks_path_stops_the_application() {
    let error = Application::configure()
        .replace_env(Env::default())
        .with_routing(|routing, _| {
            routing.health("/up").web(|route| {
                route.get("/up", || async { "status page" });
                route.post("/up", || async { "posted" });
            });
        })
        .try_create()
        .unwrap_err();

    assert_eq!(
        error,
        laravel::foundation::StartupError::Routes(vec![
            "`GET /up` can't be reached, since the health check answers `/up`: give one of them another path"
                .to_owned()
        ])
    );
}

#[tokio::test]
async fn dropping_the_last_application_or_router_releases_an_unfinished_boot() {
    for trigger in ["boot", "/", "/up"] {
        let marker = Arc::new(());
        let weak = Arc::downgrade(&marker);
        let (entered, started) = tokio::sync::oneshot::channel();
        let app = Application::configure()
            .replace_env(Env::default())
            .with_routing(|routing, _| {
                routing.health("/up").routes(|route| {
                    route.get("/", || async { "Home" });
                });
            })
            .booted(move |_| async move {
                let _ = entered.send(());
                std::future::pending::<()>().await;
                drop(marker);
            })
            .create();

        // The first waiter starts booting, then is dropped along with the last application/router.
        tokio::select! {
            biased;
            () = async move {
                if trigger == "boot" {
                    app.boot().await.unwrap();
                } else {
                    first_request(app, trigger).await;
                }
            } => panic!("boot should still be pending"),
            result = started => result.unwrap(),
        }

        assert!(
            weak.upgrade().is_none(),
            "unfinished boot retained a resource ({trigger})"
        );
    }
}

#[tokio::test]
async fn a_router_keeps_the_same_unfinished_boot_after_the_application_is_dropped() {
    let (entered, started) = tokio::sync::oneshot::channel();
    let release = Arc::new(tokio::sync::Notify::new());
    let runs = Arc::new(Mutex::new(0));
    let app = Application::configure()
        .replace_env(Env::default())
        .with_routing(|routing, _| {
            routing.health("/up").routes(|route| {
                route.get("/", || async { "Home" });
            });
        })
        .booted({
            let (release, runs) = (Arc::clone(&release), Arc::clone(&runs));
            move |_| async move {
                *runs.lock().unwrap() += 1;
                let _ = entered.send(());
                release.notified().await;
            }
        })
        .create();
    let router = app.clone().into_router();
    tokio::select! {
        biased;
        result = app.boot() => panic!("boot should still be pending: {result:?}"),
        result = started => result.unwrap(),
    }
    drop(app);
    assert_eq!(*runs.lock().unwrap(), 1);
    release.notify_one();
    for uri in ["/up", "/"] {
        let request = http::Request::get(uri)
            .header("host", "localhost")
            .body(Body::empty())
            .unwrap();
        let response = tokio::time::timeout(std::time::Duration::from_secs(5), router.clone().oneshot(request))
            .await
            .expect("the router resumes boot")
            .unwrap();
        assert_eq!(response.status(), 200);
    }
    assert_eq!(*runs.lock().unwrap(), 1);
}
