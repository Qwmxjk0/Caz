use caz::server::{Config, start};
use std::net::{IpAddr, SocketAddr};
use std::path::PathBuf;

#[global_allocator]
static ALLOCATOR: mimalloc::MiMalloc = mimalloc::MiMalloc;

const USAGE: &str = "\
Usage: caz [options]

  --bind <ip>          address to listen on (default 127.0.0.1; there is no
                       authentication, so expose it only on a trusted network)
  --port <n>           port to listen on (default 6379)
  --threads <n>        worker threads, one shard each (default: number of CPUs)
  --maxmemory <size>   RAM for data, such as 512mb or 4gb (default: 75% of the
                       container's memory limit; no limit outside a container)
  --dir <path>         move cold values to a file here instead of refusing
                       writes when RAM is full
  --persist            log every change to --dir, so that the data survives a
                       restart; a power cut can lose the last second
  --help               show this text";

fn fail(msg: &str) -> ! {
    eprintln!("caz: {msg}\n\n{USAGE}");
    std::process::exit(2)
}

/// Sizes as Redis writes them: "100", "64kb", "512mb", "4gb", "1g".
fn size(s: &str) -> Option<usize> {
    let s = s.to_ascii_lowercase();
    let digits = s.trim_end_matches(|c: char| c.is_ascii_alphabetic());
    let unit = match &s[digits.len()..] {
        "" | "b" => 1,
        "k" | "kb" => 1 << 10,
        "m" | "mb" => 1 << 20,
        "g" | "gb" => 1 << 30,
        _ => return None,
    };
    digits.parse::<usize>().ok()?.checked_mul(unit)
}

fn main() {
    let mut bind: IpAddr = [127, 0, 0, 1].into();
    let mut port = 6379;
    let mut threads = std::thread::available_parallelism().map_or(1, |n| n.get());
    let mut maxmemory = None;
    let mut dir: Option<PathBuf> = None;
    let mut persist = false;
    let mut args = std::env::args().skip(1);
    while let Some(flag) = args.next() {
        if flag == "--help" || flag == "-h" {
            println!("{USAGE}");
            return;
        }
        if flag == "--persist" {
            persist = true;
            continue;
        }
        let value = args.next().unwrap_or_else(|| fail(&format!("{flag} needs a value")));
        let bad = || -> ! { fail(&format!("bad value for {flag}: {value}")) };
        match &flag[..] {
            "--bind" => bind = value.parse().unwrap_or_else(|_| bad()),
            "--port" => port = value.parse().unwrap_or_else(|_| bad()),
            "--threads" => threads = value.parse().ok().filter(|n| (1..=1024).contains(n)).unwrap_or_else(|| bad()),
            "--maxmemory" => maxmemory = Some(size(&value).unwrap_or_else(|| bad())),
            "--dir" => dir = Some(value.into()),
            _ => fail(&format!("unknown option {flag}")),
        }
    }
    let maxmemory = maxmemory.unwrap_or_else(|| container_memory().map_or(0, |limit| limit / 4 * 3));
    if persist && dir.is_none() {
        fail("--persist needs --dir");
    }
    if dir.is_some() && maxmemory == 0 && !persist {
        fail("--dir needs --maxmemory, because there is no container memory limit to go by");
    }
    let config = Config { addr: SocketAddr::new(bind, port), threads, maxmemory, dir, persist };
    if config.tiered() {
        return_memory_sooner();
    }
    raise_fd_limit();
    exit_when_told();
    let ram = if maxmemory == 0 { String::new() } else { format!(", {} MB of RAM for data", maxmemory >> 20) };
    let what = match (config.tiered(), persist) {
        (true, true) => ", cold values and logs in ",
        (true, false) => ", cold values in ",
        _ => ", logs in ",
    };
    let files = config.dir.as_ref().map_or(String::new(), |d| format!("{what}{}", d.display()));
    match start(config) {
        Ok(addr) => println!("caz {} on {addr}: {threads} shards{ram}{files}", env!("CARGO_PKG_VERSION")),
        Err(e) => {
            eprintln!("caz: could not start: {e}");
            std::process::exit(1);
        }
    }
    loop {
        std::thread::park();
    }
}

/// The memory limit of the container this runs in, if it has one.
fn container_memory() -> Option<usize> {
    // cgroup v2, then v1, which reports a huge number for "no limit".
    ["/sys/fs/cgroup/memory.max", "/sys/fs/cgroup/memory/memory.limit_in_bytes"]
        .iter()
        .find_map(|path| std::fs::read_to_string(path).ok()?.trim().parse().ok())
        .filter(|&limit| limit < 1 << 50)
}

/// By default the allocator gives memory back in blocks of 2 MB, which rarely
/// become entirely free, and only after seconds. And a huge page that is given
/// back in part still counts in full against a container's memory limit.
fn return_memory_sooner() {
    use libmimalloc_sys::{mi_option_arena_purge_min_size, mi_option_purge_delay, mi_option_set};
    unsafe {
        mi_option_set(mi_option_arena_purge_min_size, 64); // KiB
        mi_option_set(mi_option_purge_delay, 10); // ms
        #[cfg(target_os = "linux")]
        libc::prctl(libc::PR_SET_THP_DISABLE, 1, 0, 0, 0);
    }
}

/// The first process in a container ignores SIGTERM unless it handles it, and
/// then every stop takes until the grace period runs out.
fn exit_when_told() {
    extern "C" fn exit(_: libc::c_int) {
        // What clients were told is already with the system, which writes it
        // to disk on its own, and little else is allowed in a handler.
        unsafe { libc::_exit(0) }
    }
    let exit = exit as extern "C" fn(libc::c_int);
    unsafe {
        libc::signal(libc::SIGTERM, exit as libc::sighandler_t);
        libc::signal(libc::SIGINT, exit as libc::sighandler_t);
    }
}

/// One connection takes one descriptor, and the default limit can be 256.
fn raise_fd_limit() {
    unsafe {
        let mut limit: libc::rlimit = std::mem::zeroed();
        if libc::getrlimit(libc::RLIMIT_NOFILE, &mut limit) == 0 {
            // macOS refuses anything above OPEN_MAX.
            limit.rlim_cur = limit.rlim_max.min(10240).max(limit.rlim_cur);
            libc::setrlimit(libc::RLIMIT_NOFILE, &limit);
        }
    }
}
