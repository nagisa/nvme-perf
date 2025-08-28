use perf_event_open::config::{Cpu, Opts, Proc, SampleFormat, SampleOn, WakeUp, WakeUpOn};
use perf_event_open::sample::record::Record;
use rustix::event::{PollFd, PollFlags};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc::{Sender, channel};

struct QInfo {
    qid: u32,
    delta: u16,
}

// TODO: may be interesting to also monitor individual op durations...

fn monitor_cpu(cpu_id: u32, sender: Sender<QInfo>) {
    let nvme_sq_id = std::fs::read_to_string("/sys/kernel/tracing/events/nvme/nvme_sq/id")
        .expect("nvme_sq id read")
        .trim()
        .parse()
        .expect("parse id");

    let event = perf_event_open::event::tp::Tracepoint { id: nvme_sq_id };
    let target = (Proc::ALL, Cpu(cpu_id));
    let mut opts = Opts::default();
    opts.sample_format = SampleFormat {
        raw: true,
        ..SampleFormat::default()
    };
    opts.sample_on = SampleOn::Count(1);
    opts.enable = true;
    opts.wake_up = WakeUp {
        on: WakeUpOn::Samples(1),
        ..WakeUp::default()
    };
    let counter = perf_event_open::count::Counter::new(event, target, opts).unwrap();
    let sampler = counter.sampler(10).unwrap();
    counter.enable().unwrap();
    loop {
        let poll_fd = PollFd::new(counter.file(), PollFlags::IN);
        rustix::event::poll(&mut [poll_fd], None).unwrap();
        for (_src, record) in sampler.iter() {
            let remainder = match record {
                Record::Sample(sample) => sample.raw.unwrap(),
                _ => continue,
            };
            let (remainder, tail) = remainder.split_last_chunk::<2>().unwrap();
            let (remainder, head) = remainder.split_last_chunk::<2>().unwrap();
            let (_remainder, qid) = remainder.split_last_chunk::<4>().unwrap();
            let tail = u16::from_le_bytes(*tail);
            let head = u16::from_le_bytes(*head);
            let qid = u32::from_le_bytes(*qid);
            let elements = tail.wrapping_sub(head);
            if elements != 0 {
                let _ = sender.send(QInfo {
                    qid,
                    delta: elements,
                });
            }
        }
    }
}

fn main() {
    let mut threads = vec![];
    let (tx, rx) = channel();
    for i in 0..(std::thread::available_parallelism().unwrap().get() as u32) {
        let tx = tx.clone();
        threads.push(std::thread::spawn(move || {
            monitor_cpu(i, tx);
        }));
    }
    let stop = std::sync::Arc::new(AtomicBool::new(false));
    let mut q_histograms = vec![];
    let stop_clone = stop.clone();
    ctrlc::set_handler(move || {
        stop_clone.store(true, Ordering::Relaxed);
        // just trigger the stop check in the main thread loop below
        tx.send(QInfo { qid: 0, delta: 0 }).unwrap();
    })
    .expect("Error setting Ctrl-C handler");

    for v in rx.into_iter() {
        if stop.load(Ordering::Relaxed) {
            break;
        }
        let qid_index = v.qid as usize;
        if q_histograms.len() <= qid_index {
            q_histograms.resize(qid_index + 1, histogram::Histogram::new(5, 16).unwrap());
        }
        q_histograms[qid_index].increment(v.delta as u64).unwrap();
    }

    for (qid, histogram) in q_histograms.into_iter().enumerate() {
        println!("for qid {qid}");
        let qd = histogram.percentile(50.0).unwrap();
        println!("  50%ile queue depth {qd:?}");
        let qd = histogram.percentile(95.0).unwrap();
        println!("  95%ile queue depth {qd:?}");
        let qd = histogram.percentile(99.0).unwrap();
        println!("  99%ile queue depth {qd:?}");
    }
}
