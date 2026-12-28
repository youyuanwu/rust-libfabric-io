use std::cell::RefCell;
use std::ops::{Deref, DerefMut};
use std::rc::Rc;
use std::sync::{Arc, Mutex};

/// Single-threaded ownership, the default for async endpoints and streams.
#[derive(Clone, Copy, Default)]
pub struct Local;

/// Movable handles and drivers on a domain negotiated with `FI_THREAD_SAFE`.
#[derive(Clone, Copy, Default)]
pub struct Shared;

/// The two supported ownership policies. Selected when consuming an endpoint.
pub trait Threading: Storage + Copy + Default + 'static {}
impl Threading for Local {}
impl Threading for Shared {}

// Private supertrait: only these policies may construct native completion state.
pub trait Storage {
    const SHARED: bool;
    type Ptr<T>: From<T> + Clone + Deref<Target = T> + Unpin;
    type Lock<T>: From<T> + Access<T>;

    #[cfg(feature = "tokio")]
    fn retire_tokio(
        driver: crate::CompletionDriver<Self>,
    ) -> impl Future<Output = crate::Result<()>>
    where
        Self: Threading;
}

impl Storage for Local {
    const SHARED: bool = false;
    type Ptr<T> = Rc<T>;
    type Lock<T> = RefCell<T>;

    #[cfg(feature = "tokio")]
    async fn retire_tokio(driver: crate::CompletionDriver<Self>) -> crate::Result<()> {
        driver.close()
    }
}

impl Storage for Shared {
    const SHARED: bool = true;
    type Ptr<T> = Arc<T>;
    type Lock<T> = Mutex<T>;

    #[cfg(feature = "tokio")]
    async fn retire_tokio(driver: crate::CompletionDriver<Self>) -> crate::Result<()> {
        driver.close_blocking().await
    }
}

pub trait Access<T> {
    fn access(&self) -> impl DerefMut<Target = T>;
}

impl<T> Access<T> for RefCell<T> {
    fn access(&self) -> impl DerefMut<Target = T> {
        self.borrow_mut()
    }
}

impl<T> Access<T> for Mutex<T> {
    fn access(&self) -> impl DerefMut<Target = T> {
        self.lock().expect("libfabric state poisoned")
    }
}
