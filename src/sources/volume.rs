//! Audio volume for the default sink.
//!
//! Primary backend: **libpulse** (the PulseAudio client protocol — native on
//! PipeWire via pipewire-pulse), the same backend ashell and ironbar use.
//! [`watch`] holds a subscribed connection on its own thread and pushes a
//! [`VolumeData`] on every sink/server change, so the chip updates instantly
//! when volume is changed anywhere (keybinds, pavucontrol, headphone
//! handoff) instead of lagging a poll. Writes ([`toggle_mute`],
//! [`change_volume`]) use a short-lived one-shot connection.
//!
//! Fallback: the previous CLI chain (`pactl`, then `amixer`) still backs
//! every path when no pulse server is reachable, so ALSA-only setups keep
//! working. The CLI path was previously the *primary*, which read the raw
//! ALSA `Master` control on PipeWire machines without `pactl` installed —
//! a different authority than the compositor keybinds (`wpctl`), so the
//! chip could disagree with reality (observed: sink at 116%, chip at 100%).
//!
//! Raising volume is capped at 100% ([`MAX_VOLUME_PCT`]).

use std::process::Command;

use libpulse_binding::callbacks::ListResult;
use libpulse_binding::context::subscribe::InterestMaskSet;
use libpulse_binding::context::{Context, FlagSet, State};
use libpulse_binding::mainloop::standard::{IterateResult, Mainloop};
use libpulse_binding::volume::Volume;

/// Ceiling for [`change_volume`] raises, in percent. PulseAudio/PipeWire
/// happily push a sink past 100% (software gain, distortion); the bar never
/// should. Lowering from an already->100% level still works — the cap only
/// clamps the *target*.
pub const MAX_VOLUME_PCT: i32 = 100;

#[allow(dead_code)] // volume/is_muted mirror the Go model
#[derive(Debug, Clone, PartialEq)]
pub struct VolumeData {
    pub volume: i32,
    pub string: String,
    pub is_muted: bool,
}

impl Default for VolumeData {
    fn default() -> Self {
        VolumeData {
            volume: 0,
            string: "--".to_string(),
            is_muted: false,
        }
    }
}

impl VolumeData {
    fn new(volume: i32, is_muted: bool) -> Self {
        VolumeData {
            volume,
            string: format_volume(volume, is_muted),
            is_muted,
        }
    }
}

fn format_volume(volume: i32, is_muted: bool) -> String {
    if is_muted {
        return "--%".to_string();
    }
    // the speaker icon is now a separate SVG widget (chosen by level in the module)
    format!("{}%", volume)
}

/// raw pulse volume ⇄ percent (`Volume::NORMAL` = 100%).
fn pct_from_raw(raw: u32) -> i32 {
    ((raw as f64 / Volume::NORMAL.0 as f64) * 100.0).round() as i32
}

fn raw_from_pct(pct: i32) -> u32 {
    ((pct.max(0) as f64 / 100.0) * Volume::NORMAL.0 as f64).round() as u32
}

/// The clamped target for a ±5% step from `cur` percent: raises stop at
/// [`MAX_VOLUME_PCT`] (and pull an over-amplified sink back down to it),
/// lowers stop at 0.
fn step_target_pct(cur: i32, direction: i32) -> i32 {
    if direction > 0 {
        (cur + 5).min(MAX_VOLUME_PCT)
    } else {
        (cur - 5).max(0)
    }
}

// ---------------------------------------------------------------------------
// libpulse: event-driven watcher (primary read path)
// ---------------------------------------------------------------------------

/// Pump `ml` until `ctx` is ready. `Err` when the connection fails (no pulse
/// server) — callers fall back to the CLI chain.
fn pump_until_ready(ml: &mut Mainloop, ctx: &Context) -> Result<(), ()> {
    loop {
        match ml.iterate(true) {
            IterateResult::Success(_) => {}
            IterateResult::Quit(_) | IterateResult::Err(_) => return Err(()),
        }
        match ctx.get_state() {
            State::Ready => return Ok(()),
            State::Failed | State::Terminated => return Err(()),
            _ => {}
        }
    }
}

/// Connect a fresh standard-mainloop context. `Err` = no pulse server.
fn connect(name: &str) -> Result<(Mainloop, Context), ()> {
    let mut ml = Mainloop::new().ok_or(())?;
    let mut ctx = Context::new(&ml, name).ok_or(())?;
    ctx.connect(None, FlagSet::NOFLAGS, None).map_err(|_| ())?;
    pump_until_ready(&mut ml, &ctx)?;
    Ok((ml, ctx))
}

/// A slot a libpulse introspection callback fills; [`pump_slot`] iterates the
/// mainloop until it lands. `Slot<Option<T>>` distinguishes "no answer yet"
/// (outer `None`) from "answered: absent" (inner `None`).
type Slot<T> = std::rc::Rc<std::cell::RefCell<Option<T>>>;

fn slot<T>() -> Slot<T> {
    std::rc::Rc::new(std::cell::RefCell::new(None))
}

/// Pump `ml` until `s` is filled; `None` when the mainloop dies first.
fn pump_slot<T>(ml: &mut Mainloop, s: &Slot<T>) -> Option<T> {
    loop {
        if let Some(v) = s.borrow_mut().take() {
            return Some(v);
        }
        match ml.iterate(true) {
            IterateResult::Success(_) => {}
            _ => return None,
        }
    }
}

/// Query the default sink's `(volume%, muted)` through `ctx`, pumping `ml`
/// until the two-step introspection (server info → sink info) completes.
fn query_default_sink(ml: &mut Mainloop, ctx: &Context) -> Option<(i32, bool)> {
    let sink = default_sink_name(ml, ctx)?;
    let out: Slot<Option<(i32, bool)>> = slot();
    {
        let out = out.clone();
        ctx.introspect()
            .get_sink_info_by_name(&sink, move |res| match res {
                ListResult::Item(info) => {
                    *out.borrow_mut() = Some(Some((pct_from_raw(info.volume.avg().0), info.mute)));
                }
                ListResult::End => {
                    let mut o = out.borrow_mut();
                    if o.is_none() {
                        *o = Some(None); // sink vanished between the two steps
                    }
                }
                ListResult::Error => *out.borrow_mut() = Some(None),
            });
    }
    pump_slot(ml, &out)?
}

/// Spawn the volume watcher: an unbounded stream of [`VolumeData`], one on
/// start and one per change. Primary path is a libpulse connection subscribed
/// to sink+server events (server events cover default-sink switches, e.g.
/// bluetooth); when no pulse server is reachable the thread degrades to
/// polling the CLI chain at 1 Hz, preserving the old behavior.
pub fn watch() -> tokio::sync::mpsc::UnboundedReceiver<VolumeData> {
    let (tx, rx) = tokio::sync::mpsc::unbounded_channel();
    std::thread::Builder::new()
        .name("volume-watch".into())
        .spawn(move || {
            if pulse_watch_loop(&tx).is_err() {
                cli_poll_loop(&tx);
            }
        })
        .ok();
    rx
}

/// The event loop on the watcher thread. Returns `Err` only when a pulse
/// connection could never be established (→ CLI fallback); once connected,
/// a dropped connection re-queries through reconnects instead of giving up.
fn pulse_watch_loop(tx: &tokio::sync::mpsc::UnboundedSender<VolumeData>) -> Result<(), ()> {
    use std::rc::Rc;
    use std::sync::atomic::{AtomicBool, Ordering};

    let (mut ml, mut ctx) = connect("ezbar-volume-watch")?;

    // one initial reading so the chip isn't "--" until the first change
    if let Some((v, m)) = query_default_sink(&mut ml, &ctx) {
        let _ = tx.send(VolumeData::new(v, m));
    }

    // subscribe: sink events (volume/mute) + server events (default-sink change)
    let dirty = Rc::new(AtomicBool::new(true));
    {
        let dirty = dirty.clone();
        ctx.set_subscribe_callback(Some(Box::new(move |_, _, _| {
            dirty.store(true, Ordering::Relaxed);
        })));
    }
    ctx.subscribe(InterestMaskSet::SINK | InterestMaskSet::SERVER, |_| {});

    while let IterateResult::Success(_) = ml.iterate(true) {
        if matches!(ctx.get_state(), State::Failed | State::Terminated) {
            break;
        }
        if dirty.swap(false, Ordering::Relaxed) {
            if let Some((v, m)) = query_default_sink(&mut ml, &ctx) {
                if tx.send(VolumeData::new(v, m)).is_err() {
                    return Ok(()); // bar shut down
                }
            }
        }
    }
    // connection dropped after having worked (pipewire restart?) — poll CLI
    // until the receiver goes away rather than leaving the chip frozen.
    cli_poll_loop(tx);
    Ok(())
}

fn cli_poll_loop(tx: &tokio::sync::mpsc::UnboundedSender<VolumeData>) {
    loop {
        if tx.send(cli_update_volume()).is_err() {
            return;
        }
        std::thread::sleep(std::time::Duration::from_secs(1));
    }
}

// ---------------------------------------------------------------------------
// reads/writes: pulse one-shot first, CLI fallback
// ---------------------------------------------------------------------------

pub fn update_volume() -> VolumeData {
    if let Ok((mut ml, ctx)) = connect("ezbar-volume") {
        if let Some((v, m)) = query_default_sink(&mut ml, &ctx) {
            return VolumeData::new(v, m);
        }
    }
    cli_update_volume()
}

pub fn toggle_mute() {
    if pulse_toggle_mute().is_some() {
        return;
    }
    cli_toggle_mute();
}

/// direction: +1 to raise (capped at [`MAX_VOLUME_PCT`]), -1 to lower (by 5%).
pub fn change_volume(direction: i32) {
    if pulse_change_volume(direction).is_some() {
        return;
    }
    cli_change_volume(direction);
}

/// Pump `ml` until the pending operation flags completion.
fn pump_done(ml: &mut Mainloop, done: &std::rc::Rc<std::cell::Cell<bool>>) -> Option<()> {
    while !done.get() {
        match ml.iterate(true) {
            IterateResult::Success(_) => {}
            _ => return None,
        }
    }
    Some(())
}

fn pulse_toggle_mute() -> Option<()> {
    use std::cell::Cell;
    use std::rc::Rc;

    let (mut ml, ctx) = connect("ezbar-volume-mute").ok()?;
    let (_, muted) = query_default_sink(&mut ml, &ctx)?;
    let sink = default_sink_name(&mut ml, &ctx)?;
    let done = Rc::new(Cell::new(false));
    {
        let done = done.clone();
        ctx.introspect().set_sink_mute_by_name(
            &sink,
            !muted,
            Some(Box::new(move |_| done.set(true))),
        );
    }
    pump_done(&mut ml, &done)
}

fn pulse_change_volume(direction: i32) -> Option<()> {
    use std::cell::Cell;
    use std::rc::Rc;

    let (mut ml, ctx) = connect("ezbar-volume-set").ok()?;
    let sink = default_sink_name(&mut ml, &ctx)?;

    // read the sink's current ChannelVolumes so channel count is preserved
    let cur: Slot<Option<libpulse_binding::volume::ChannelVolumes>> = slot();
    {
        let cur = cur.clone();
        ctx.introspect()
            .get_sink_info_by_name(&sink, move |res| match res {
                ListResult::Item(info) => *cur.borrow_mut() = Some(Some(info.volume)),
                ListResult::End => {
                    let mut c = cur.borrow_mut();
                    if c.is_none() {
                        *c = Some(None);
                    }
                }
                ListResult::Error => *cur.borrow_mut() = Some(None),
            });
    }
    let mut cvol = pump_slot(&mut ml, &cur)??;

    let target = step_target_pct(pct_from_raw(cvol.avg().0), direction);
    cvol.set(cvol.len(), Volume(raw_from_pct(target)));

    let done = Rc::new(Cell::new(false));
    {
        let done = done.clone();
        ctx.introspect().set_sink_volume_by_name(
            &sink,
            &cvol,
            Some(Box::new(move |_| done.set(true))),
        );
    }
    pump_done(&mut ml, &done)
}

fn default_sink_name(ml: &mut Mainloop, ctx: &Context) -> Option<String> {
    let name: Slot<Option<String>> = slot();
    {
        let name = name.clone();
        ctx.introspect().get_server_info(move |si| {
            *name.borrow_mut() = Some(si.default_sink_name.as_ref().map(|s| s.to_string()));
        });
    }
    pump_slot(ml, &name)?
}

// ---------------------------------------------------------------------------
// CLI fallback (the previous primary): pactl, then amixer
// ---------------------------------------------------------------------------

fn cli_update_volume() -> VolumeData {
    let (volume, is_muted) = cli_get_volume_info();
    VolumeData::new(volume, is_muted)
}

fn cli_get_volume_info() -> (i32, bool) {
    if let Some(v) = get_pulseaudio_volume() {
        return v;
    }
    if let Some(v) = get_alsa_volume() {
        return v;
    }
    (0, false)
}

fn get_pulseaudio_volume() -> Option<(i32, bool)> {
    let output = Command::new("pactl")
        .args(["get-sink-volume", "@DEFAULT_SINK@"])
        .output()
        .ok()?;
    if !output.status.success() {
        return None;
    }
    let text = String::from_utf8_lossy(&output.stdout);
    for line in text.lines() {
        if line.contains("Volume:") {
            let parts: Vec<&str> = line.split('/').collect();
            if parts.len() >= 2 {
                let vp = parts[1].trim().trim_end_matches('%').trim();
                if let Ok(volume) = vp.parse::<i32>() {
                    let mute = Command::new("pactl")
                        .args(["get-sink-mute", "@DEFAULT_SINK@"])
                        .output();
                    let is_muted = match mute {
                        Ok(m) => String::from_utf8_lossy(&m.stdout).contains("Mute: yes"),
                        Err(_) => false,
                    };
                    return Some((volume, is_muted));
                }
            }
        }
    }
    None
}

fn get_alsa_volume() -> Option<(i32, bool)> {
    let output = Command::new("amixer")
        .args(["get", "Master"])
        .output()
        .ok()?;
    if !output.status.success() {
        return None;
    }
    let text = String::from_utf8_lossy(&output.stdout);
    for line in text.lines() {
        if line.contains('[') && line.contains('%') {
            let start = line.find('[');
            let end = line.find("%]");
            if let (Some(s), Some(e)) = (start, end) {
                if let Ok(volume) = line[s + 1..e].parse::<i32>() {
                    let is_muted = line.contains("[off]");
                    return Some((volume, is_muted));
                }
            }
        }
    }
    None
}

fn cli_toggle_mute() {
    let res = Command::new("pactl")
        .args(["set-sink-mute", "@DEFAULT_SINK@", "toggle"])
        .status();
    if res.map(|s| !s.success()).unwrap_or(true) {
        let _ = Command::new("amixer")
            .args(["set", "Master", "toggle"])
            .status();
    }
}

fn cli_change_volume(direction: i32) {
    let change = direction * 5;
    let sign = if change > 0 { "+" } else { "" };
    let pulse = Command::new("pactl")
        .args([
            "set-sink-volume",
            "@DEFAULT_SINK@",
            &format!("{}{}%", sign, change),
        ])
        .status();
    if pulse.map(|s| !s.success()).unwrap_or(true) {
        let alsa_dir = if change > 0 {
            format!("{}%+", change)
        } else {
            format!("{}%-", -change)
        };
        let _ = Command::new("amixer")
            .args(["set", "Master", &alsa_dir])
            .status();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn formats_by_level() {
        assert_eq!(format_volume(0, false), "0%");
        assert_eq!(format_volume(20, false), "20%");
        assert_eq!(format_volume(40, false), "40%");
        assert_eq!(format_volume(80, false), "80%");
        assert_eq!(format_volume(50, true), "--%");
    }

    #[test]
    fn pct_raw_roundtrip_at_the_landmarks() {
        assert_eq!(pct_from_raw(Volume::NORMAL.0), 100);
        assert_eq!(pct_from_raw(0), 0);
        assert_eq!(raw_from_pct(100), Volume::NORMAL.0);
        assert_eq!(raw_from_pct(0), 0);
        assert_eq!(pct_from_raw(raw_from_pct(55)), 55);
    }

    #[test]
    fn step_target_caps_raises_and_floors_lowers() {
        assert_eq!(step_target_pct(50, 1), 55);
        assert_eq!(step_target_pct(97, 1), 100); // capped, not 102
        assert_eq!(step_target_pct(100, 1), 100); // pinned at the cap
        assert_eq!(step_target_pct(116, 1), 100); // over-amplified sink pulled back
        assert_eq!(step_target_pct(50, -1), 45);
        assert_eq!(step_target_pct(3, -1), 0); // floored, not negative
        assert_eq!(step_target_pct(116, -1), 111); // lowering never jumps to the cap
    }
}
