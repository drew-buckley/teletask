use std::{collections::VecDeque, sync::Arc, time::Duration};

use tokio::{
    sync::{oneshot, Mutex},
    task::JoinHandle,
    time::sleep,
};

#[derive(Clone)]
pub enum TickingTaskState<E>
where
    E: std::error::Error,
{
    Starting,
    Running,
    Stopping,
    Stopped,
    Failing(Arc<E>),
    Failed(Arc<E>),
    Timeout,
}

#[derive(Clone)]
pub enum TaskEndState<E>
where
    E: std::error::Error,
{
    Stopped,
    Failed(Arc<E>),
    Timeout,
}

impl<E> Into<Option<TaskEndState<E>>> for &TickingTaskState<E>
where
    E: std::error::Error,
{
    fn into(self) -> Option<TaskEndState<E>> {
        match self {
            TickingTaskState::Stopped => Some(TaskEndState::Stopped),
            TickingTaskState::Failed(err) => Some(TaskEndState::Failed(err.clone())),
            TickingTaskState::Timeout => Some(TaskEndState::Timeout),
            _ => None,
        }
    }
}

#[async_trait::async_trait]
pub trait TickingTask<E>: Sync + Send + 'static
where
    E: std::error::Error + Sync + Send + 'static,
{
    async fn on_start(&mut self) -> Result<(), error::TickingTaskError<E>>;
    async fn tick(&mut self) -> Result<(), error::TickingTaskError<E>>;
    async fn on_close(&mut self, ending_state: TaskEndState<E>);
}

pub struct TeletaskHandle<E>
where
    E: std::error::Error,
{
    state: Arc<Mutex<Arc<TickingTaskState<E>>>>,
    errors: Arc<Mutex<VecDeque<Arc<E>>>>,
    close_tx: Option<oneshot::Sender<()>>,
    join_handle: Option<JoinHandle<()>>,
}

impl<E> TeletaskHandle<E>
where
    E: std::error::Error + Sync + Send,
{
    fn new(
        state: Arc<Mutex<Arc<TickingTaskState<E>>>>,
        errors: Arc<Mutex<VecDeque<Arc<E>>>>,
        close_tx: oneshot::Sender<()>,
        join_handle: JoinHandle<()>,
    ) -> Self {
        Self {
            state,
            errors,
            close_tx: Some(close_tx),
            join_handle: Some(join_handle),
        }
    }

    pub async fn errors(&self) -> VecDeque<Arc<E>> {
        let errors = self.errors.lock().await;
        errors.clone()
    }

    pub fn signal_close(&mut self) -> Result<(), error::SignalCloseError> {
        if let Some(close_tx) = self.close_tx.take() {
            close_tx
                .send(())
                .map_err(|_| error::SignalCloseError::NoReceiver)
        } else {
            Err(error::SignalCloseError::AlreadySignaled)
        }
    }

    pub async fn join(mut self) {
        if let Some(join_handle) = self.join_handle.take() {
            let _ = join_handle.await;
        }
    }

    pub async fn state(&self) -> Arc<TickingTaskState<E>> {
        self.state.lock().await.clone()
    }
}

struct TeletaskRunner<T, E>
where
    T: TickingTask<E> + 'static,
    E: std::error::Error + Sync + Send + 'static,
{
    task_core: T,
    close_rx: oneshot::Receiver<()>,
    state: Arc<Mutex<Arc<TickingTaskState<E>>>>,
    errors: Arc<Mutex<VecDeque<Arc<E>>>>,
    tick_timeout: Duration,
}

impl<T, E> TeletaskRunner<T, E>
where
    T: TickingTask<E> + 'static,
    E: std::error::Error + Sync + Send + 'static,
{
    fn new(
        task_core: T,
        close_rx: oneshot::Receiver<()>,
        state: Arc<Mutex<Arc<TickingTaskState<E>>>>,
        errors: Arc<Mutex<VecDeque<Arc<E>>>>,
        tick_timeout: Option<Duration>,
    ) -> Self {
        Self {
            task_core,
            close_rx,
            state,
            errors,
            tick_timeout: tick_timeout.unwrap_or(Duration::MAX),
        }
    }

    async fn run(mut self) {
        let should_continue = if let Err(err) = self.task_core.on_start().await {
            !self.process_error(err).await.is_fatal()
        } else {
            true
        };

        let success = if should_continue {
            self.update_state(TickingTaskState::Running).await;
            loop {
                tokio::select! {
                    res = self.task_core.tick() => {
                        if let Err(err) = res {
                            if self.process_error(err).await.is_fatal() {
                                break false;
                            }
                        }
                    }

                    _ = sleep(self.tick_timeout) => {
                        self.update_state(TickingTaskState::Timeout).await;
                        break false;
                    }

                    _ = &mut self.close_rx => {
                        break true;
                    }
                }
            }
        } else {
            false
        };

        if success {
            self.update_state(TickingTaskState::Stopping).await;
        }

        let end_state: Option<TaskEndState<E>> = self.get_state().await.as_ref().into();
        // safe to unwrap; our states will always be valid here
        let end_state = end_state.unwrap();
        self.task_core.on_close(end_state).await;

        self.transition_to_stopped().await;
    }

    async fn update_state(&mut self, new_state: TickingTaskState<E>) {
        let mut state = self.state.lock().await;
        *state = Arc::new(new_state);
    }

    async fn enqueue_tolerable_error(&mut self, error: E) {
        let mut errors = self.errors.lock().await;
        if errors.len() < errors.capacity() {
            errors.push_back(Arc::new(error));
        }
    }

    async fn process_error(&mut self, error: error::TickingTaskError<E>) -> error::ErrorSeverity {
        let (error, severity) = error.split_out();
        match severity {
            error::ErrorSeverity::Fatal => {
                self.update_state(TickingTaskState::Failing(Arc::new(error)))
                    .await;
            }
            error::ErrorSeverity::Tolerable => {
                self.enqueue_tolerable_error(error).await;
            }
        }

        severity
    }

    async fn transition_to_stopped(&mut self) {
        let mut state = self.state.lock().await;
        let error = match &*state.clone() {
            TickingTaskState::Failing(err) => Some(err.clone()),
            TickingTaskState::Failed(err) => Some(err.clone()),
            _ => None,
        };

        if let Some(error) = error {
            *state = Arc::new(TickingTaskState::Failed(error));
        } else {
            *state = Arc::new(TickingTaskState::Stopped);
        }
    }

    async fn get_state(&self) -> Arc<TickingTaskState<E>> {
        self.state.lock().await.clone()
    }
}

pub async fn spawn_teletask<T, E>(
    ticking_task: T,
    tolerable_error_queue_size: usize,
    tick_timeout: Option<Duration>,
) -> TeletaskHandle<E>
where
    T: TickingTask<E> + 'static,
    E: std::error::Error + Sync + Send + 'static,
{
    let (close_tx, close_rx) = oneshot::channel();
    let state = Arc::new(Mutex::new(Arc::new(TickingTaskState::<E>::Starting)));
    let state_clone = state.clone();
    let errors = Arc::new(Mutex::new(VecDeque::with_capacity(
        tolerable_error_queue_size,
    )));
    let errors_clone = errors.clone();

    let join_handle = tokio::spawn(async move {
        let runner = TeletaskRunner::new(
            ticking_task,
            close_rx,
            state_clone,
            errors_clone,
            tick_timeout,
        );
        runner.run().await;
    });

    TeletaskHandle::new(state, errors, close_tx, join_handle)
}

// async fn run_teletask<T, E>(mut ticking_task: T, mut close_rx: oneshot::Receiver<()>, state: Arc<Mutex<TickingTaskState<E>>>)
// where
//     T: TickingTask<E> + 'static,
//     E: std::error::Error + Sync + Send + 'static
// {
//     loop {
//         tokio::select! {
//             res = ticking_task.tick() => {

//             }

//             _ = &mut close_rx => {
//                 break;
//             }
//         }
//     }
// }

pub mod error {
    #[derive(Debug, Copy, Clone)]
    pub enum ErrorSeverity {
        Fatal,
        Tolerable,
    }

    impl ErrorSeverity {
        pub fn is_fatal(&self) -> bool {
            match self {
                ErrorSeverity::Fatal => true,
                ErrorSeverity::Tolerable => false,
            }
        }
    }

    #[derive(Debug)]
    pub struct TickingTaskError<E>
    where
        E: std::error::Error,
    {
        cause: E,
        severity: ErrorSeverity,
    }

    impl<E> TickingTaskError<E>
    where
        E: std::error::Error,
    {
        pub fn split_out(self) -> (E, ErrorSeverity) {
            (self.cause, self.severity)
        }
    }

    impl<E> std::fmt::Display for TickingTaskError<E>
    where
        E: std::error::Error,
    {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            write!(f, "")
        }
    }

    impl<E> std::error::Error for TickingTaskError<E> where E: std::error::Error {}

    #[derive(Debug)]
    pub enum SignalCloseError {
        NoReceiver,
        AlreadySignaled,
    }

    impl std::fmt::Display for SignalCloseError {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            write!(f, "")
        }
    }

    impl std::error::Error for SignalCloseError {}
}
