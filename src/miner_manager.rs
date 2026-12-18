use crate::config::AppConfig;
use crate::kick_api::{
    build_http_client, claim_available_rewards, get_channel_info, get_live_points, get_ws_token,
};
use crate::state::SharedState;
use crate::ws_watcher::run_ws_watcher;
use futures_util::stream::{self, StreamExt};
use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::watch;
use tokio::time::sleep;
use tracing::{debug, info};

pub async fn run_miner_loop(config: AppConfig, state: SharedState) {
    let global_client = build_http_client(None);
    let mut account_clients: HashMap<String, reqwest::Client> = HashMap::new();
    for acc in &config.Accounts {
        let client = build_http_client(acc.proxy.as_deref());
        account_clients.insert(acc.alias.clone(), client);
    }

    // Pick first available account token for authenticated channel status checks
    let primary_token = config.Accounts.first().map(|a| a.token.clone());

    // Active watcher stop senders: key = (alias, streamer)
    let mut active_watchers: HashMap<(String, String), watch::Sender<bool>> = HashMap::new();
    let mut cycle_count: u64 = 0;
    let points_refresh_active = Arc::new(AtomicBool::new(false));

    info!(
        "Starting miner loop with interval of {}s across {} streamers and {} accounts",
        config.Check_interval,
        config.Streamers.len(),
        config.Accounts.len()
    );

    // Initial immediate balance fetch for all accounts in background so watchers can start immediately
    let bg_accounts = config.Accounts.clone();
    let bg_account_clients = account_clients.clone();
    let bg_global_client = global_client.clone();
    let bg_state = Arc::clone(&state);

    tokio::spawn(async move {
        // Let main loop detect live streamers and connect WS viewers FIRST with zero WAF pressure
        sleep(Duration::from_secs(20)).await;
        info!("Background points balance fetcher started gently for all accounts...");
        let mut fail_streak = 0u32;
        for acc in &bg_accounts {
            let acc_client = bg_account_clients
                .get(&acc.alias)
                .cloned()
                .unwrap_or_else(|| bg_global_client.clone());

            for streamer in &acc.streamers {
                if let Some(pts) =
                    get_live_points(&acc_client, streamer, &acc.token, acc.proxy.as_deref()).await
                {
                    fail_streak = 0;
                    let mut s = bg_state.write().await;
                    s.set_points(&acc.alias, streamer, pts);
                    sleep(Duration::from_millis(650)).await;
                } else {
                    fail_streak += 1;
                    // Exponential backoff if Kick WAF throttles
                    let backoff_ms = if fail_streak >= 3 { 8000 } else { 1500 };
                    sleep(Duration::from_millis(backoff_ms)).await;
                }
            }
        }
        info!("Background initial points balance fetch complete!");
    });

    // Hourly background Kick Rewards Hub auto-claimer (Daily Reward, Weekly Reward, Christmas/Seasonal cases)
    let rw_accounts = config.Accounts.clone();
    let rw_clients = account_clients.clone();
    let rw_fallback = global_client.clone();
    tokio::spawn(async move {
        sleep(Duration::from_secs(90)).await;
        loop {
            let mut total_claimed = 0u32;
            for acc in &rw_accounts {
                let acc_client = rw_clients
                    .get(&acc.alias)
                    .cloned()
                    .unwrap_or_else(|| rw_fallback.clone());
                total_claimed += claim_available_rewards(
                    &acc_client,
                    &acc.alias,
                    &acc.token,
                    acc.proxy.as_deref(),
                )
                .await;
                sleep(Duration::from_millis(350)).await;
            }
            if total_claimed > 0 {
                info!(
                    "🎁 RewardsHub sweep complete: claimed {total_claimed} crate(s) across {} accounts",
                    rw_accounts.len()
                );
            }
            sleep(Duration::from_secs(3600)).await;
        }
    });

    loop {
        cycle_count += 1;
        debug!("Miner check cycle #{cycle_count}");

        // 1. Check online status for all streamers (using primary account token to avoid Cloudflare 403)
        let mut live_streamers: HashMap<String, (u64, u64, u64)> = HashMap::new(); // streamer -> (channel_id, user_id, stream_id)
        let mut confirmed_offline: HashSet<String> = HashSet::new();
        for streamer in &config.Streamers {
            if let Some(details) = get_channel_info(
                &global_client,
                streamer,
                primary_token.as_deref(),
                None,
            )
            .await
            {
                {
                    let mut s = state.write().await;
                    s.update_streamer_online(
                        streamer,
                        details.is_live,
                        details.livestream_id,
                        Some(details.channel_id),
                    );
                }
                if details.is_live {
                    if let Some(ls_id) = details.livestream_id {
                        live_streamers.insert(
                            streamer.clone(),
                            (details.channel_id, details.user_id, ls_id),
                        );
                    }
                } else {
                    confirmed_offline.insert(streamer.clone());
                }
            }
            // stagger between streamer checks to avoid WAF rate limit
            sleep(Duration::from_millis(250)).await;
        }

        if !live_streamers.is_empty() {
            info!(
                "Live streamers detected ({}): {:?}",
                live_streamers.len(),
                live_streamers.keys().collect::<Vec<_>>()
            );
        }

        // 2. Only stop watchers if Kick CONFIRMED the streamer went offline (never drop on transient 429)
        active_watchers.retain(|(alias, streamer), stop_tx| {
            if confirmed_offline.contains(streamer) {
                info!("[{alias}] Streamer {streamer} went offline; stopping watcher");
                let _ = stop_tx.send(true);
                false
            } else {
                !stop_tx.is_closed()
            }
        });

        // 3. Collect watchers to launch up to max_concurrent and acquire WS tokens with bounded concurrency (4x)
        let mut launch_tasks = Vec::new();
        for acc in &config.Accounts {
            let mut current_watching_count = active_watchers
                .keys()
                .filter(|(alias, _)| alias == &acc.alias)
                .count();

            for streamer in &acc.streamers {
                if current_watching_count >= acc.max_concurrent {
                    break;
                }
                let key = (acc.alias.clone(), streamer.clone());
                if active_watchers.contains_key(&key) {
                    continue;
                }
                if let Some(&(channel_id, user_id, livestream_id)) = live_streamers.get(streamer) {
                    let acc_client = account_clients
                        .get(&acc.alias)
                        .cloned()
                        .unwrap_or_else(|| global_client.clone());
                    current_watching_count += 1;
                    launch_tasks.push((
                        acc.alias.clone(),
                        streamer.clone(),
                        channel_id,
                        user_id,
                        livestream_id,
                        acc.token.clone(),
                        acc.proxy.clone(),
                        acc_client,
                    ));
                }
            }
        }

        if !launch_tasks.is_empty() {
            let abort_ws = Arc::new(AtomicBool::new(false));
            let results: Vec<_> = stream::iter(launch_tasks.into_iter().map(|t| {
                let abort_flag = Arc::clone(&abort_ws);
                async move {
                    if abort_flag.load(Ordering::Relaxed) {
                        return (t.0, t.1, t.2, t.4, None);
                    }
                    debug!("[{}] Acquiring WS token for live streamer {}", t.0, t.1);
                    let tok_opt = get_ws_token(&t.7, &t.1, t.2, t.3, &t.5, t.6.as_deref()).await;
                    sleep(Duration::from_millis(140)).await;
                    (t.0, t.1, t.2, t.4, tok_opt)
                }
            }))
            .buffer_unordered(4)
            .collect()
            .await;

            let mut ws_fail_streak = 0u32;
            for (a_alias, s_name, channel_id, livestream_id, tok_opt) in results {
                if let Some(ws_token) = tok_opt {
                    ws_fail_streak = 0;
                    let key = (a_alias.clone(), s_name.clone());
                    if active_watchers.contains_key(&key) {
                        continue;
                    }
                    let (stop_tx, stop_rx) = watch::channel(false);
                    active_watchers.insert(key, stop_tx);
                    let shared = Arc::clone(&state);
                    tokio::spawn(async move {
                        run_ws_watcher(
                            a_alias,
                            s_name,
                            channel_id,
                            livestream_id,
                            ws_token,
                            shared,
                            stop_rx,
                        )
                        .await;
                    });
                } else {
                    ws_fail_streak += 1;
                    if ws_fail_streak >= 4 {
                        abort_ws.store(true, Ordering::Relaxed);
                    }
                }
            }
        }

        // 4. Refresh points asynchronously (every 4 cycles) with bounded concurrency so watcher loop never stalls
        if cycle_count % 4 == 0
            && !live_streamers.is_empty()
            && points_refresh_active
                .compare_exchange(false, true, Ordering::SeqCst, Ordering::SeqCst)
                .is_ok()
        {
            let refresh_guard = Arc::clone(&points_refresh_active);
            let bg_accs = config.Accounts.clone();
            let bg_clients = account_clients.clone();
            let bg_fallback = global_client.clone();
            let bg_live: Vec<String> = live_streamers.keys().cloned().collect();
            let bg_st = Arc::clone(&state);

            tokio::spawn(async move {
                let mut jobs = Vec::new();
                for acc in &bg_accs {
                    let cli = bg_clients
                        .get(&acc.alias)
                        .cloned()
                        .unwrap_or_else(|| bg_fallback.clone());
                    for live_s in &bg_live {
                        if acc.streamers.contains(live_s) {
                            jobs.push((acc.alias.clone(), live_s.clone(), acc.token.clone(), acc.proxy.clone(), cli.clone()));
                        }
                    }
                }
                stream::iter(jobs.into_iter().map(|(al, st_n, tok, prx, cli)| {
                    let st_ref = Arc::clone(&bg_st);
                    async move {
                        if let Some(pts) = get_live_points(&cli, &st_n, &tok, prx.as_deref()).await {
                            let mut s = st_ref.write().await;
                            s.set_points(&al, &st_n, pts);
                        }
                        sleep(Duration::from_millis(100)).await;
                    }
                }))
                .buffer_unordered(4)
                .collect::<Vec<_>>()
                .await;
                refresh_guard.store(false, Ordering::SeqCst);
            });
        }

        sleep(Duration::from_secs(config.Check_interval)).await;
    }
}
