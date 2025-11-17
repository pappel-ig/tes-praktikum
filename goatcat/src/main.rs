use clap::Parser;
use clap_derive::Parser;
use csv::Writer;
use itertools::{repeat_n, Itertools};
use sha2::{Digest, Sha256};
use std::collections::HashSet;
use std::fs::OpenOptions;
use std::os::unix::process::ExitStatusExt;
use std::process::{ExitStatus, Stdio};
use std::sync::mpsc::Receiver;
use std::sync::mpsc::{Sender, SyncSender};
use std::sync::mpsc;
use std::thread;
use std::thread::JoinHandle;
use rand::rng;
use rand::seq::IndexedRandom;


#[derive(Parser, Debug)]
#[command(version, about, long_about = None)]
struct ProgramArgs {
    #[arg(
        short = 'f',
        help = "only add first occurrence of each unique output",
        default_value = "false"
    )]
    first: bool,
    #[arg(
        short = 'r',
        help = "random mode",
        default_value = "false",
        conflicts_with = "ascii_random"
    )]
    random: bool,
    #[arg(
        short = 'd',
        help = "print",
        default_value = "false",
    )]
    debug: bool,

}

struct ExecutionStats {
    path: String,
    exit_code: ExitStatus,
    output: String
}

#[derive(serde::Serialize)]
struct FuzzingResult {
    path: String,
    output: String,
}

fn process_pattern(patterns: Vec<String>, chars: Vec<char>, tx_input: SyncSender<String>) -> JoinHandle<()> {
    thread::spawn(move || {
        for pattern in patterns {
            let k = pattern.chars().filter(|&c| c == 'x').count();
            if k == 0 {
                continue;
            }
            for combo in repeat_n(chars.clone(), k).multi_cartesian_product() {
                let mut picks = combo.iter();
                let filled: String = pattern
                    .chars()
                    .map(|ch| if ch == 'x' { *picks.next().unwrap() } else { ch })
                    .collect();
                tx_input.send(format!("/{}.txt", filled)).unwrap();
            }
        }
    })
}

fn random(tx_input: SyncSender<String>, alphabet: Vec<char>) -> JoinHandle<()> {
    let mut alphabet = alphabet.clone();
    alphabet.push('/');
    thread::spawn(move || {
        loop {
            let input = (1..rand::random_range(1..=5))
                .map(|_| {alphabet.choose(&mut rng())})
                .filter(|c| c.is_some())
                .map(|c| {c.unwrap()})
                .collect::<String>();
            tx_input.send(format!("/{}.txt", input)).unwrap();
        }
    })
}

fn input_handler(rx_input: Receiver<String>, tx_output: Sender<ExecutionStats>) -> JoinHandle<()> {
    thread::spawn(move || {
        for input in rx_input {
            let result = std::process::Command::new("./goatcat-bin")
                .arg(&input)
                .stdout(Stdio::piped())
                .output();
            if let Ok(output) = result {
                let text = String::from_utf8_lossy(&output.stdout);
                tx_output.send(ExecutionStats {
                    path: input,
                    exit_code: output.status,
                    output: text.parse::<String>().unwrap().replace("\n", "<LF>")
                }).unwrap();
            } else {
                tx_output.send(ExecutionStats {
                    path: input,
                    exit_code: ExitStatus::from_raw(1),
                    output: "Error executing command".to_string()
                }).unwrap();
            }
        }
    })
}

fn output_handler(rx_output: Receiver<ExecutionStats>, args: ProgramArgs) -> JoinHandle<()> {
    thread::spawn(move || {
        let mut seen_outputs: HashSet<String> = HashSet::new();
        let mut count = 0;
        let mut wtr = Writer::from_writer(OpenOptions::new()
                                              .create(true)
                                              .truncate(true)
                                              .write(true)
                                              .open("output.txt")
                                              .unwrap());
        for stats in rx_output {
            if args.debug {
                if count % 1 == 0 {
                    println!("arg={}, iterations={}, exitCode={}", stats.path.escape_default(), count, stats.exit_code);
                }
                count += 1;
            }
            if stats.exit_code.success() {
                let hash = hash_string(&stats.output);
                if seen_outputs.contains(&hash) && args.first {
                    continue;
                }
                if seen_outputs.insert(hash) {
                    println!("Path={}, Output={}", stats.path, stats.output);
                }
                wtr.serialize(FuzzingResult {
                    path: stats.path,
                    output: stats.output,
                }).unwrap();
                wtr.flush().unwrap()
            }
        }
    })
}

fn hash_string(s: &String) -> String {
    let mut hasher = Sha256::new();
    hasher.update(s.as_bytes());
    let result = hasher.finalize();
    format!("{:x}", result)
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let args = ProgramArgs::parse();
    
    let (tx_input, rx_input): (SyncSender<String>, Receiver<String>) = mpsc::sync_channel(2000);
    let (tx_output, rx_output): (Sender<ExecutionStats>, Receiver<ExecutionStats>) = mpsc::channel();

    let patterns = vec![
        "x".to_string(),
        "xx".to_string(),
        "x/x".to_string(),
        "x/xx".to_string(),
        "xx/x".to_string(),
        "xx/xx".to_string(),
    ];
    let chars = vec![
        'y',
        'a',
        'h',
        '2',
        'j',
        '6',
        '9',
        'l',
        'm',
        'z',
        'p',
        'e',
    ];

    let mut threads = Vec::new();

    if args.random {
        threads.push(random(tx_input, chars));
    } else {
        threads.push(process_pattern(patterns, chars, tx_input));
    }
    threads.push(input_handler(rx_input, tx_output));
    threads.push(output_handler(rx_output, args));

    for handle in threads {
        handle.join().unwrap();
    }

    Ok(())
}
