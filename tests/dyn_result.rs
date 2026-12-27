use std::{assert_matches, error::Error, fmt::Debug, io};

use anyhow::Context;
use tenure::policy::Restart;
use tenure::{AttemptError, Completion, DynSource, Handle, Supervisor, TaskContext, TaskError};

type BoxError = Box<dyn Error + Send + Sync>;

async fn check_destinations<E>(
    submit: impl Fn() -> Handle<(), E>,
    attempts: u32,
    context: Option<&str>,
) where
    E: Debug + AsRef<dyn Error + Send + Sync> + Send + Sync + 'static,
{
    let as_anyhow = |done: Completion<(), E>| -> anyhow::Result<()> {
        done.into_dyn_result()?;
        Ok(())
    };
    let as_boxed = |done: Completion<(), E>| -> Result<(), BoxError> {
        done.into_dyn_result()?;
        Ok(())
    };
    let report = as_anyhow(submit().await).unwrap_err();
    let boxed = as_boxed(submit().await).unwrap_err();
    for error in [&*report, &*boxed] {
        assert_matches!(
            error.downcast_ref::<TaskError<DynSource<E>>>(),
            Some(TaskError::Failed { attempts: n, .. }) if *n == attempts
        );
        let attempt = error.source().unwrap();
        assert!(attempt.is::<AttemptError<DynSource<E>>>());
        let mut cause = attempt.source().unwrap();
        if let Some(message) = context {
            assert_eq!(cause.to_string(), message);
            cause = cause.source().unwrap();
        }
        let original = cause.downcast_ref::<io::Error>().unwrap();
        assert_eq!(original.kind(), io::ErrorKind::ConnectionReset);
        assert!(original.source().is_none());
    }
}

#[tokio::test(start_paused = true)]
async fn anyhow_preserves_context_after_typed_retry() {
    let supervisor = Supervisor::new().unwrap();
    let submit = || {
        supervisor
            .task(|_: TaskContext| async {
                Err(io::Error::from(io::ErrorKind::ConnectionReset)).context("reading response")
            })
            .policy(
                Restart::on_failure()
                    .max_retries(1)
                    .retry_if(|e: &anyhow::Error| e.is::<io::Error>()),
            )
            .submit("request")
            .unwrap()
    };
    check_destinations(submit, 2, Some("reading response")).await;
}

#[tokio::test]
async fn boxed_error_exposes_the_original_cause_directly() {
    let supervisor = Supervisor::new().unwrap();
    let submit = || {
        supervisor
            .submit("request", |_: TaskContext| async {
                Err::<(), BoxError>(io::Error::from(io::ErrorKind::ConnectionReset).into())
            })
            .unwrap()
    };
    check_destinations(submit, 1, None).await;
}
