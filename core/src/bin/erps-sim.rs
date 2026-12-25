//! Prints how long players wait and how fair their matches are, for several player counts.
use erps::{
    rating::RatingBasis,
    simulation::{run, Quality, Scenario},
};

fn scenario(online: usize, seed: u64) -> Scenario {
    let mut scenario = Scenario {
        online,
        seed,
        // Few players make few matches per hour, so small worlds run longer.
        hours: match online {
            0..=99 => 200.0,
            100..=999 => 48.0,
            1000..=9999 => 12.0,
            _ => 4.0,
        },
        ..Default::default()
    };
    scenario.config.bot_fill.enabled = true;
    // One difficulty that knows nothing about the people: as good as the average player.
    scenario.bot_skill = Some(1000.0);
    scenario
}
/// Runs all scenarios on at most `workers` threads and keeps their order.
fn run_all(scenarios: Vec<(String, Scenario)>, workers: usize) -> Vec<(String, Quality)> {
    let next = std::sync::atomic::AtomicUsize::new(0);
    let results = std::sync::Mutex::new(vec![None; scenarios.len()]);
    std::thread::scope(|scope| {
        for _ in 0..workers.min(scenarios.len()) {
            scope.spawn(|| loop {
                let at = next.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                let Some((name, scenario)) = scenarios.get(at) else {
                    return;
                };
                let quality = run(scenario);
                results.lock().expect("no panic while holding results")[at] =
                    Some((name.clone(), quality));
            });
        }
    });
    let results = results
        .into_inner()
        .expect("no panic while holding results");
    results.into_iter().flatten().collect()
}
fn print(title: &str, results: Vec<(String, Quality)>) {
    println!("\n## {title}\n");
    println!("| scenario | matches | with bots | people in those | wait median | wait 95% | longest | stuck | rating gap | skill range | win bias | win bias 95% | rating~skill | rating error | games | slowest round |");
    println!("|---|--:|--:|--:|--:|--:|--:|--:|--:|--:|--:|--:|--:|--:|--:|--:|");
    for (name, q) in results {
        println!(
            "| {name} | {} | {:.0}% | {:.1} | {} s | {} s | {} s | {} | {:.0} | {:.0} | {:.1}% | {:.1}% | {:.2} | {:.0} | {:.0} | {:.1} ms |",
            q.matches,
            100.0 * q.bot_matches as f64 / q.matches.max(1) as f64,
            q.people_in_bot_matches,
            q.wait_median,
            q.wait_p95,
            q.wait_longest,
            q.stuck,
            q.rating_gap,
            q.skill_range,
            100.0 * q.win_bias,
            100.0 * q.win_bias_p95,
            q.correlation,
            q.rating_error,
            q.games_per_player,
            q.slowest_round_us as f64 / 1000.0,
        );
    }
}

fn main() -> anyhow::Result<()> {
    let mut seed = 1;
    let mut workers = 12;
    let mut args = std::env::args().skip(1);
    let mut reports = Vec::new();
    while let Some(arg) = args.next() {
        let mut number = || -> anyhow::Result<u64> {
            Ok(args
                .next()
                .ok_or_else(|| anyhow::anyhow!("{arg} needs a number"))?
                .parse()?)
        };
        match arg.as_str() {
            "--seed" => seed = number()?,
            "--workers" => workers = number()?.clamp(1, 24) as usize,
            "players" | "bots" | "strength" | "blocks" | "absent" | "years" | "ratings" | "premades" => reports.push(arg),
            _ => anyhow::bail!(
                "Usage: erps-sim [players] [bots] [strength] [blocks] [absent] [years] [ratings] [premades] [--seed N] [--workers N]"
            ),
        }
    }
    if reports.is_empty() {
        reports = [
            "players", "bots", "strength", "blocks", "ratings", "premades",
        ]
        .map(String::from)
        .into();
    }
    for report in reports {
        match report.as_str() {
            "players" => {
                let counts = [
                    1, 2, 3, 5, 8, 10, 12, 15, 20, 25, 30, 50, 100, 200, 500, 5_000, 50_000,
                ];
                let mut scenarios = Vec::new();
                for bots in [false, true] {
                    for online in counts {
                        let mut s = scenario(online, seed);
                        s.config.bot_fill.enabled = bots;
                        let kind = if bots { "bots" } else { "people only" };
                        scenarios.push((format!("{online} online, {kind}"), s));
                    }
                }
                print("Players online", run_all(scenarios, workers));
            }
            "bots" => {
                let mut scenarios = Vec::new();
                for online in [10, 20, 50, 100, 200, 500] {
                    for after in [30, 60, 90, 120, 180] {
                        let mut s = scenario(online, seed);
                        s.config.bot_fill.after_seconds = after;
                        s.config.bot_fill.few_online = 0;
                        scenarios.push((format!("{online} online, bots after {after} s"), s));
                    }
                }
                print("When bots step in", run_all(scenarios, workers));
                let mut scenarios = Vec::new();
                for online in [5, 10, 20, 30, 50, 200] {
                    for join in [0, 10, 30] {
                        let mut s = scenario(online, seed);
                        s.config.bot_fill.join_after_seconds = join;
                        scenarios.push((format!("{online} online, others join after {join} s"), s));
                    }
                }
                print("Who joins a match with bots", run_all(scenarios, workers));
            }
            "strength" => {
                let mut scenarios = Vec::new();
                for online in [10, 30, 200, 500] {
                    for skill in [600.0, 800.0, 1000.0, 1200.0] {
                        let mut s = scenario(online, seed);
                        s.bot_skill = Some(skill);
                        scenarios.push((format!("{online} online, bots play like {skill}"), s));
                    }
                }
                print("Bots of unknown strength", run_all(scenarios, workers));
            }
            "blocks" => {
                let mut scenarios = Vec::new();
                for (bots, counts) in [(true, [10, 30, 100, 500]), (false, [30, 100, 500, 5_000])] {
                    for online in counts {
                        for (name, blocked, from) in [
                            ("nobody blocks", 0, 1.0),
                            ("everybody blocks 3", 3, 1.0),
                            ("everybody blocks 3 of the same 10%", 3, 0.1),
                        ] {
                            let mut s = scenario(online, seed);
                            s.config.bot_fill.enabled = bots;
                            s.blocked_players = blocked;
                            s.blocked_from = from;
                            let kind = if bots { "bots" } else { "people only" };
                            scenarios.push((format!("{online} online, {kind}, {name}"), s));
                        }
                    }
                }
                print("Blocked players", run_all(scenarios, workers));
            }
            "absent" => {
                // Several worlds each, or chance looks like an effect.
                println!("\n## Blocked and absent players, medians of 5 seeds (lowest..highest)\n");
                println!("| scenario | matches | called off | wait median | wait 95% | wait longest | stuck | win bias | slowest round |");
                println!("|---|--:|--:|--:|--:|--:|--:|--:|--:|");
                let mut scenarios = Vec::new();
                for bots in [true, false] {
                    let counts: &[usize] = match bots {
                        true => &[1, 5, 10, 20, 30, 50, 100, 200, 500, 5_000, 50_000],
                        false => &[30, 100, 500, 5_000, 50_000],
                    };
                    for online in counts {
                        for (name, blocked, no_show) in [
                            ("neither", 0, 0.0),
                            ("everybody blocks 3", 3, 0.0),
                            ("1% absent", 0, 0.01),
                            ("both", 3, 0.01),
                        ] {
                            for world in 0..5 {
                                let mut s = scenario(*online, seed + world);
                                s.config.bot_fill.enabled = bots;
                                s.blocked_players = blocked;
                                s.no_show = no_show;
                                let kind = if bots { "bots" } else { "people only" };
                                scenarios.push((format!("{online} online, {kind}, {name}"), s));
                            }
                        }
                    }
                }
                for worlds in run_all(scenarios, workers).chunks(5) {
                    let of = |value: &dyn Fn(&Quality) -> f64, digits: usize| {
                        let mut all: Vec<f64> = worlds.iter().map(|(_, q)| value(q)).collect();
                        all.sort_by(f64::total_cmp);
                        format!(
                            "{:.digits$} ({:.digits$}..{:.digits$})",
                            all[2], all[0], all[4]
                        )
                    };
                    println!(
                        "| {} | {} | {}% | {} | {} | {} | {} | {}% | {} ms |",
                        worlds[0].0,
                        of(&|q| q.matches as f64, 0),
                        of(
                            &|q| 100.0 * q.voided as f64 / (q.voided + q.matches).max(1) as f64,
                            1
                        ),
                        of(&|q| q.wait_median as f64, 0),
                        of(&|q| q.wait_p95 as f64, 0),
                        of(&|q| q.wait_longest as f64, 0),
                        of(&|q| q.stuck as f64, 0),
                        of(&|q| 100.0 * q.win_bias, 1),
                        of(&|q| q.slowest_round_us as f64 / 1e3, 1),
                    );
                }
            }
            "years" => {
                println!("\n## After very many matches, bots included\n");
                println!("| scenario | games each | rating spread | rating~skill | wait median | wait 95% | win bias | skill range |");
                println!("|---|--:|--:|--:|--:|--:|--:|--:|");
                let mut scenarios = Vec::new();
                for online in [100, 500] {
                    for (name, basis, pull) in [
                        ("team average (today)", RatingBasis::Team, 0.0),
                        ("own rating", RatingBasis::Player, 0.0),
                        ("team average, 0.2% back", RatingBasis::Team, 0.002),
                        ("team average, 0.5% back", RatingBasis::Team, 0.005),
                        ("team average, 1% back", RatingBasis::Team, 0.01),
                    ] {
                        for hours in [100.0, 400.0, 1600.0] {
                            let mut s = scenario(online, seed);
                            s.hours = hours;
                            s.warmup_hours = hours * 0.8;
                            s.pull = pull;
                            s.config.five_v_five_rating_basis = basis;
                            scenarios.push((format!("{online} online, {name}"), s));
                        }
                    }
                }
                for (name, q) in run_all(scenarios, workers) {
                    println!(
                        "| {name} | {:.0} | {:.0} | {:.2} | {} s | {} s | {:.1}% | {:.0} |",
                        q.games_per_player,
                        q.rating_spread,
                        q.correlation,
                        q.wait_median,
                        q.wait_p95,
                        100.0 * q.win_bias,
                        q.skill_range,
                    );
                }
            }
            "ratings" => {
                let mut scenarios = Vec::new();
                for basis in [RatingBasis::Player, RatingBasis::Team] {
                    for (k, first_k, first_games) in [
                        (20.0, 40.0, 10),
                        (20.0, 60.0, 20),
                        (30.0, 60.0, 20),
                        (40.0, 80.0, 20),
                    ] {
                        // About 25, 65 and 260 matches per player.
                        for hours in [10.0, 25.0, 100.0] {
                            let mut s = scenario(500, seed);
                            s.hours = hours;
                            s.fresh_ratings = true;
                            s.config.five_v_five_rating_basis = basis;
                            s.config.elo_established_k = k;
                            s.config.elo_provisional_k = first_k;
                            s.config.elo_provisional_matches = first_games;
                            scenarios.push((
                                format!(
                                    "{basis:?}, K {k}, first {first_games}: {first_k}, {hours} h"
                                ),
                                s,
                            ));
                        }
                    }
                }
                print("Everybody starts at 1000", run_all(scenarios, workers));
            }
            _ => {
                let mut scenarios = Vec::new();
                for relax in [0, 120, 180, 300] {
                    for online in [50, 500] {
                        for premade_share in [0.2, 0.8] {
                            let mut s = scenario(online, seed);
                            s.config.bot_fill.enabled = false;
                            s.config.five_v_five_relax_seconds = relax;
                            s.premade_share = premade_share;
                            let share = premade_share * 100.0;
                            scenarios.push((
                                format!("{online} online, premades {share}%, relax {relax} s"),
                                s,
                            ));
                        }
                    }
                }
                print("Premades against solos", run_all(scenarios, workers));
            }
        }
    }
    Ok(())
}
