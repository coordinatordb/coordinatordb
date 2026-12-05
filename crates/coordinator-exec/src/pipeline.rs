use std::collections::VecDeque;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::mpsc;

use coordinator_types::{Error, Result};

use crate::worker::WorkerPool;

/** The scheduling state of one processor in a block pipeline. */
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum Status {
    Ready,
    NeedData,
    PortFull,
    Finished,
    Cancelled,
}

/** One owned unit of work and the processors that must finish before it. */
pub(crate) struct Processor<T> {
    dependencies: Vec<usize>,
    work: Box<dyn FnOnce() -> Result<T> + Send + 'static>,
}

impl<T> Processor<T> {
    pub(crate) fn new(
        dependencies: Vec<usize>,
        work: impl FnOnce() -> Result<T> + Send + 'static,
    ) -> Self {
        Self {
            dependencies,
            work: Box::new(work),
        }
    }
}

/**
 * Run a dependency graph on the shared query pool, keeping at most `workers` processors
 * in flight. Results retain processor order, and when several processors fail the error
 * with the lowest graph index wins, matching a sequential walk of the same graph.
 */
pub(crate) fn run<T: Send + 'static>(
    workers: usize,
    processors: Vec<Processor<T>>,
) -> Result<Vec<T>> {
    if processors.is_empty() {
        return Ok(Vec::new());
    }
    for (index, processor) in processors.iter().enumerate() {
        if processor
            .dependencies
            .iter()
            .any(|&dependency| dependency >= index)
        {
            return Err(Error::internal(
                "a pipeline processor dependency must have a lower index",
            ));
        }
    }
    if workers <= 1 || processors.len() == 1 {
        return processors
            .into_iter()
            .map(|processor| (processor.work)())
            .collect();
    }
    let workers = workers
        .min(WorkerPool::capacity().max(1))
        .clamp(1, processors.len());

    let count = processors.len();
    let mut states = Vec::with_capacity(count);
    let mut dependents = vec![Vec::new(); count];
    let mut remaining = Vec::with_capacity(count);
    let mut ready = VecDeque::new();
    for (index, processor) in processors.iter().enumerate() {
        remaining.push(processor.dependencies.len());
        for &dependency in &processor.dependencies {
            dependents[dependency].push(index);
        }
        if processor.dependencies.is_empty() {
            states.push(Status::Ready);
            ready.push_back(index);
        } else {
            states.push(Status::NeedData);
        }
    }

    let (send, receive) = mpsc::channel();
    let mut jobs: Vec<_> = processors
        .into_iter()
        .map(|processor| Some(processor.work))
        .collect();
    let mut running = 0usize;
    let mut finished = 0usize;
    let mut results: Vec<Option<Result<T>>> = (0..count).map(|_| None).collect();
    while finished < count {
        while running < workers && !ready.is_empty() {
            let index = ready.pop_front().expect("ready queue is not empty");
            let work = jobs[index].take().expect("ready processor has a job");
            let sender = send.clone();
            running += 1;
            WorkerPool::spawn_cooperative(move || {
                let result = catch_unwind(AssertUnwindSafe(work)).unwrap_or_else(|panic| {
                    let text = panic
                        .downcast_ref::<&str>()
                        .map(|text| (*text).to_owned())
                        .or_else(|| panic.downcast_ref::<String>().cloned())
                        .unwrap_or_default();
                    Err(Error::internal(format!(
                        "a pipeline processor panicked: {text}"
                    )))
                });
                let _ = sender.send((index, result));
            });
        }
        if running == 0 {
            return Err(Error::internal(
                "pipeline stalled without a ready processor",
            ));
        }
        let (index, result) = WorkerPool::receive(&receive)
            .map_err(|_| Error::internal("a pipeline worker stopped without a result"))?;
        running -= 1;
        finished += 1;
        states[index] = if result.is_err() {
            Status::Cancelled
        } else {
            Status::Finished
        };
        results[index] = Some(result);
        if running < workers {
            for &waiting in &ready {
                states[waiting] = Status::Ready;
            }
        }
        for &dependent in &dependents[index] {
            remaining[dependent] -= 1;
            if remaining[dependent] == 0 {
                states[dependent] = Status::Ready;
                ready.push_back(dependent);
            }
        }
        if running >= workers {
            for &waiting in &ready {
                states[waiting] = Status::PortFull;
            }
        }
    }

    let mut first_error = None;
    let mut output = Vec::with_capacity(count);
    for result in results {
        match result.expect("every processor finished") {
            Ok(value) => output.push(Some(value)),
            Err(error) => {
                first_error.get_or_insert(error);
                output.push(None);
            }
        }
    }
    match first_error {
        Some(error) => Err(error),
        None => Ok(output
            .into_iter()
            .map(|value| value.expect("successful processor has a value"))
            .collect()),
    }
}

#[cfg(test)]
mod tests {
    use std::sync::{Arc, Mutex};

    use super::*;

    #[test]
    fn dependencies_finish_before_their_dependents() {
        let order = Arc::new(Mutex::new(Vec::new()));
        let mut processors = Vec::new();
        for (index, dependencies) in [(0, vec![]), (1, vec![0]), (2, vec![])] {
            let order = Arc::clone(&order);
            processors.push(Processor::new(dependencies, move || {
                order.lock().unwrap().push(index);
                Ok(index)
            }));
        }
        let output = run(3, processors).unwrap();
        assert_eq!(output, vec![0, 1, 2]);
        let order = order.lock().unwrap();
        assert!(
            order.iter().position(|&index| index == 0).unwrap()
                < order.iter().position(|&index| index == 1).unwrap()
        );
    }

    #[test]
    fn the_lowest_processor_index_supplies_the_error() {
        let first = Processor::new(Vec::new(), || {
            std::thread::sleep(std::time::Duration::from_millis(10));
            Err::<(), _>(Error::internal("first"))
        });
        let second = Processor::new(Vec::new(), || Err::<(), _>(Error::internal("second")));
        let error = run(2, vec![first, second]).unwrap_err();
        assert_eq!(error.message(), "first");
    }

    #[test]
    fn nested_pipelines_do_not_wait_for_a_free_worker() {
        let processors = (0..8)
            .map(|_| {
                Processor::new(Vec::new(), || {
                    let inner = (0..2)
                        .map(|value| Processor::new(Vec::new(), move || Ok(value)))
                        .collect();
                    Ok(run(2, inner)?.into_iter().sum::<usize>())
                })
            })
            .collect();
        assert_eq!(run(8, processors).unwrap(), vec![1; 8]);
    }
}
