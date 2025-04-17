#[cfg(feature = "failpoints")]
mod imp {
    use std::{
        any::{Any, TypeId},
        cell::UnsafeCell,
        pin::Pin,
    };

    use futures::Future;

    type Maybe<T> = Result<T, Nothing>;

    #[derive(Debug)]
    pub enum Nothing {
        TypeNotMatch(TypeId),
        AtAll,
    }

    #[derive(Debug, Eq, PartialEq)]
    pub enum Flavor {
        Async,
        Sync,
    }

    pub struct InputContext {
        pub val: &'static mut dyn Any,
        pub flavor: Flavor,
    }

    thread_local! {
        pub static CTX_IN: UnsafeCell<Option<InputContext>> = UnsafeCell::new(None);
        pub static CTX_ASYNC: UnsafeCell<Option<Pin<Box<dyn Future<Output = ()>>>>> = UnsafeCell::new(None);
    }

    // Safety: You are safe as long as you don't extend the lifetime out the
    // argument of `call`! (Though it is &'static mut.)
    pub unsafe fn inject_call<T: 'static>(
        name: &str,
        call: impl Fn(Maybe<&mut T>) + Send + Sync + 'static,
    ) -> Result<(), String> {
        fail::cfg_callback(name, move || {
            CTX_IN.with(|v| {
                let cx = &mut *v.get() as &mut Option<InputContext>;
                call(cx.as_mut().ok_or(Nothing::AtAll).and_then(|cx| {
                    let v = &mut cx.val;
                    let id = v.type_id();
                    v.downcast_mut().ok_or(Nothing::TypeNotMatch(id))
                }));
            })
        })
    }

    pub unsafe fn inject_async_call<T: 'static>(
        name: &str,
        call: impl Fn(Maybe<&mut T>) -> Pin<Box<dyn Future<Output = ()>>> + Send + Sync + 'static,
    ) -> Result<(), String> {
        fail::cfg_callback(name, move || {
            CTX_IN.with(|v| {
                let cx = &mut *v.get() as &mut Option<InputContext>;
                let fut = call(cx.as_mut().ok_or(Nothing::AtAll).and_then(|cx| {
                    if cx.flavor != Flavor::Async {
                        panic!("injecting an async call into a synchronous context");
                    }
                    let v = &mut cx.val;
                    let id = v.type_id();
                    v.downcast_mut().ok_or(Nothing::TypeNotMatch(id))
                }));
                CTX_ASYNC.with(|v| *v.get() = Some(fut))
            })
        })
    }
}

#[macro_export]
macro_rules! fail_point_val {
    (async ctx $e:expr; $t:expr) => {
        #[cfg(feature = "failpoints")]
        unsafe {
            use $crate::fail_util::imp::{Flavor, InputContext, CTX_ASYNC, CTX_IN};
            let val_0 = &mut $e;
            let val = std::mem::transmute(val_0 as &mut dyn ::std::any::Any);
            let cx = InputContext {
                val,
                flavor: Flavor::Async,
            };
            CTX_IN.with(|v| *v.get() = Some(cx));
            ::fail::fail_point!($t);
            if let Some(fut) = CTX_ASYNC.with(|o| (&mut *o.get()).take()) {
                fut.await;
            }
            CTX_IN.with(|v| *v.get() = None);
        }
    };

    (ctx $e:expr; $t:expr) => {
        #[cfg(feature = "failpoints")]
        unsafe {
            use $crate::fail_util::imp::{Flavor, InputContext, CTX_IN};
            let val_0 = &mut $e;
            let val = std::mem::transmute(val_0 as &mut dyn ::std::any::Any);
            let cx = InputContext {
                val,
                flavor: Flavor::Sync,
            };
            CTX_IN.with(|v| *v.get() = Some(cx));
            ::fail::fail_point!($t);
            CTX_IN.with(|v| *v.get() = None);
        }
    };
}

#[cfg(test)]
mod test {
    use super::imp::inject_call;

    #[cfg(feature = "failpoints")]
    #[test]
    fn basic() {
        let val = || {
            fail_point_val!(ctx 41i32; "somewhat");
            42
        };

        unsafe {
            inject_call::<i32>("somewhat", |v| println!("we got {v:?}")).unwrap();
        }
        println!("val = {}", val())
    }

    #[cfg(feature = "failpoints")]
    #[test]
    fn complex() {
        let val = || {
            let s1 = "foo".to_owned();
            let s2 = "bar".to_owned();
            let mut t = (s1, s2);
            fail_point_val!(ctx t; "somewhat");
            t
        };

        unsafe {
            inject_call::<(String, String)>("somewhat", |v| {
                println!("we got {v:?}");
                v.unwrap().0 = "baz".to_string();
            })
            .unwrap();
        }
        println!("val = {:?}", val())
    }

    #[cfg(feature = "failpoints")]
    #[tokio::test]
    async fn r#async() {
        use std::time::Duration;

        use futures::FutureExt;

        use crate::fail_util::imp::inject_async_call;

        let val = || async {
            fail_point_val!(async ctx 41i32; "somewhat");
            42
        };

        unsafe {
            inject_async_call::<i32>("somewhat", |v| {
                println!("we got {v:?}");
                let v = *v.unwrap();
                async move {
                    for i in 0..10 {
                        tokio::time::sleep(Duration::from_secs(1)).await;
                        println!("...and {}", v + i);
                    }
                }
                .boxed()
            })
            .unwrap();
        }
        println!("val = {}", val().await)
    }
}
