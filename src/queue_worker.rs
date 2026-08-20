use fieldservice_dead_letter_worker::{field_job::{decide_failure, FailureDecision, FieldServiceJob}, infrai_queue::{InfraiQueue, QueueClientError}};
use std::{future::Future, pin::Pin, task::{Context, Poll, RawWaker, RawWakerVTable, Waker}};
use thiserror::Error;

const MAX_ATTEMPTS: u8 = 3;
const SOURCE_QUEUE: &str = "fieldservice";

#[derive(Debug, Error)]
enum WorkerError { #[error(transparent)] Queue(#[from] QueueClientError) }

fn main() -> Result<(), WorkerError> { block_on(run_once()) }

async fn run_once() -> Result<(), WorkerError> {
    let queue = InfraiQueue::from_env()?;
    let messages = queue.consume::<FieldServiceJob>(SOURCE_QUEUE, 10, 60).await?;
    for message in messages {
        match decide_failure(message.payload, MAX_ATTEMPTS) {
            FailureDecision::Retry => println!("retry scheduled for message {}", message.message_id),
            FailureDecision::DeadLetter(dead_letter) => {
                let publish_key = format!("dead-letter-{}-{}", dead_letter.job.work_order_id, dead_letter.job.failed_attempts);
                queue.publish("fieldservice-dead-letter", &dead_letter, &publish_key).await?;
                queue.ack(SOURCE_QUEUE, &message.message_id).await?;
                println!("dead-lettered work order {}; technician follow-up required", dead_letter.job.work_order_id);
            }
        }
    }
    Ok(())
}

fn block_on<F: Future>(future: F) -> F::Output {
    fn raw_waker() -> RawWaker { fn clone(_: *const ()) -> RawWaker { raw_waker() } fn no_op(_: *const ()) {} RawWaker::new(std::ptr::null(), &RawWakerVTable::new(clone, no_op, no_op, no_op)) }
    let waker = unsafe { Waker::from_raw(raw_waker()) }; let mut context = Context::from_waker(&waker); let mut future = Box::pin(future);
    loop { match Pin::as_mut(&mut future).poll(&mut context) { Poll::Ready(output) => return output, Poll::Pending => std::thread::yield_now() } }
}
