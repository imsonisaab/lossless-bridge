//! Monochrome / Tidal lossless tier.
//!
//! Endpoints taken from the working Python resolver (`daemon.py` v2.4.0) and
//! verified live 2026-12-04:
//!   GET {base}/search/tracks?q=<query>&limit=20
//!       -> { "tracks": [ { id, title, artistNames[], duration(ms), isrc,
//!                          playable } ] }
//!   GET {base}/track/<id>
//!       -> FLAC stream, HTTP 206 with Range. Verified `fLaC` magic at
//!          24-bit / 44.1 kHz / stereo.
//!
//! The Python version probed each host with a blocking call on a worker thread
//! before searching; here the search call itself proves the mirror is alive, so
//! the mirror costs one round trip instead of two.
//!
//! Candidate selection is deliberately strict, because a wrong pick plays the
//! wrong song and a loose pick can drag in a lyric video, a live cut or a
//! remix. In order:
//!   1. ISRC, when both sides have one, is the primary match key — it is the
//!      only field that identifies a recording rather than a name.
//!   2. Artist agreement. An artist match outranks bit depth: a 24-bit rip of
//!      the wrong artist is worse than a 16-bit rip of the right one.
//!   3. Title agreement.
//!   4. Bit depth, then duration.
//! A candidate more than `DURATION_GUARD_MS` from Spotify's duration, or one
//! whose title carries a version token the query never asked for, is dropped
//! outright instead of being ranked.

use std::time::Duration;

use crate::resolver::Resolved;

const SEARCH_TIMEOUT: Duration = Duration::from_millis(9000);
/// A candidate more than this far from Spotify's duration is a different
/// recording, not the track. 30 s absorbs fades, radio edits and the 10-20 s
/// catalogue drift real film songs carry; version tokens (live/remix) are
/// rejected separately, so the guard no longer needs to be tight.
const DURATION_GUARD_MS: i64 = 30_000;

/// A candidate whose title matches exactly and whose artist agrees may differ
/// by this much: remasters, film edits and Spotify's own metadata drift.
const EXACT_MATCH_DURATION_GUARD_MS: i64 = 120_000;

/// Title tokens that mean "not the recording Spotify reported". A candidate
/// carrying one the query did not ask for is rejected, not demoted.
const VERSION_TOKENS: &[&str] = &[
    "remix",
    "reprise",
    "live",
    "cover",
    "karaoke",
    "instrumental",
    "slowed",
    "sped",
    "extended",
    "unplugged",
    "acoustic",
    "lofi",
    "mashup",
    "edit",
    "demo",
    "piano",
    "tribute",
    "orchestral",
    "8d",
    "dialogue",
    "dialog",
    "scene",
    "skit",
    "interview",
    "commentary",
    "ringtone",
];

/// FLAC depth assumed when the mirror does not report one; 16-bit is the floor
/// a real FLAC release can have.
const DEFAULT_BIT_DEPTH: u8 = 16;

/// Search Monochrome and return the best FLAC candidate for `query`.
///
/// `isrc` may be empty: with no ISRC on the query side, or none on the
/// candidate side, matching falls back to artist/title/duration.
pub async fn search(
    client: &reqwest::Client,
    query: &str,
    wanted_ms: u32,
    wanted_artist: &str,
    wanted_title: &str,
) -> Option<Resolved> {
    search_with_isrc(client, query, wanted_ms, wanted_artist, wanted_title, "").await
}

/// Same as [`search`], with the query's ISRC as an extra match key.
pub async fn search_with_isrc(
    client: &reqwest::Client,
    query: &str,
    wanted_ms: u32,
    wanted_artist: &str,
    wanted_title: &str,
    wanted_isrc: &str,
) -> Option<Resolved> {
    // Tokens the caller explicitly asked for; a version token the query never
    // mentioned disqualifies a candidate.
    let mut allowed: Vec<String> = version_tokens(query);
    for t in version_tokens(wanted_title) {
        if !allowed.contains(&t) {
            allowed.push(t);
        }
    }
    let wanted_isrc = normalise_isrc(wanted_isrc);

    let q = Query {
        wanted_ms,
        wanted_artist,
        wanted_title,
        wanted_isrc: &wanted_isrc,
        allowed_tokens: &allowed,
    };

    for base in crate::SOURCES.iter() {
        let url = format!(
            "{base}/search/tracks?q={}&limit=20",
            urlencoding::encode(query)
        );
        let resp = match client
            .get(&url)
            .header("User-Agent", crate::USER_AGENT)
            .timeout(SEARCH_TIMEOUT)
            .send()
            .await
        {
            Ok(r) if r.status().is_success() => r,
            _ => continue,
        };

        let data: serde_json::Value = match resp.json().await {
            Ok(v) => v,
            Err(_) => continue,
        };

        let Some(items) = data.get("tracks").and_then(|t| t.as_array()) else {
            continue;
        };

        if let Some(r) = best_from_tracks(items, base, &q) {
            return Some(r);
        }
    }
    None
}

/// Rank the search-result items and return the best lossless candidate, or
/// `None` when nothing resembles the request. Pure so it is testable without a
/// live mirror: an empty `tracks` array, or one with no usable candidate,
/// yields `None` rather than a panic.
fn best_from_tracks(items: &[serde_json::Value], base: &str, q: &Query<'_>) -> Option<Resolved> {
    let mut best: Option<(Score, Resolved)> = None;

    for t in items {
        let Some(id) = t.get("id").and_then(|i| i.as_str()) else {
            continue;
        };

        // Unplayable, out of duration, a version token the query did not ask
        // for, or a non-matching ISRC: not a candidate.
        let Some(score) = candidate_score(t, q) else {
            continue;
        };

        // Label the listener sees: "24 bit / 96 kHz lossless" style, never the
        // provider name. 44.1 kHz is the catalogue rate; 16 bit is the floor.
        let stream = format!("{base}/track/{id}");
        let depth = score.bit_depth;
        // Listener-facing label only. 24-bit masters say "Hi-Res"; everything
        // else is plain lossless. No provider name, no fake bitrate.
        let tier = if depth >= 24 {
            format!("{depth} bit / 44.1 kHz Hi-Res Lossless")
        } else {
            format!("{depth} bit / 44.1 kHz Lossless")
        };
        let res = Resolved::new(stream, &tier, "FLAC", 1000, "monochrome")
            .with_depth(depth, 44_100);

        let keep = match &best {
            Some((best_score, _)) => score.better_than(best_score),
            None => true,
        };
        if keep {
            best = Some((score, res));
        }
    }

    // Strict match gate: ISRC match always wins; otherwise require BOTH real
    // title agreement (>= 0.5) AND artist agreement when an artist was given.
    // Previously `artist_score + title_score > 0.0` let a completely different
    // song by the same artist (title_score == 0.0) or wrong artist pass!
    match best {
        Some((score, r))
            if score.isrc_match
                || (score.title_score >= 0.5
                    && (q.wanted_artist.is_empty() || score.artist_score > 0.0)) =>
        {
            Some(r)
        }
        _ => None,
    }
}

/// What the caller asked for, normalised once per resolve.
struct Query<'a> {
    wanted_ms: u32,
    wanted_artist: &'a str,
    wanted_title: &'a str,
    wanted_isrc: &'a str,
    allowed_tokens: &'a [String],
}

/// A ranked candidate: the fields that decide which recording is the right one.
///
/// `better_than` orders by ISRC first, then artist, then title, then bit depth,
/// then duration proximity — an artist match always outranks bit depth.
struct Score {
    isrc_match: bool,
    artist_score: f64,
    title_score: f64,
    bit_depth: u8,
    dur_delta: i64,
}

impl Score {
    fn better_than(&self, other: &Self) -> bool {
        if self.isrc_match != other.isrc_match {
            return self.isrc_match;
        }
        if self.artist_score != other.artist_score {
            return self.artist_score > other.artist_score;
        }
        if self.title_score != other.title_score {
            return self.title_score > other.title_score;
        }
        if self.bit_depth != other.bit_depth {
            return self.bit_depth > other.bit_depth;
        }
        self.dur_delta < other.dur_delta
    }
}

/// Read the identity of one search result, or `None` if it is unusable.
fn candidate_score(t: &serde_json::Value, q: &Query<'_>) -> Option<Score> {
    if t.get("playable").and_then(|p| p.as_bool()) == Some(false) {
        return None;
    }

    let title = t.get("title").and_then(|v| v.as_str()).unwrap_or("");
    let artists = t
        .get("artistNames")
        .and_then(|a| a.as_array())
        .map(|arr| {
            arr.iter()
                .filter_map(|v| v.as_str())
                .collect::<Vec<_>>()
                .join(", ")
        })
        .unwrap_or_default();

    let isrc = normalise_isrc(t.get("isrc").and_then(|i| i.as_str()).unwrap_or(""));

    // Duration in milliseconds, tolerating a seconds-valued field.
    let raw = t
        .get("duration")
        .and_then(|d| d.as_i64())
        .or_else(|| t.get("duration").and_then(|d| d.as_f64()).map(|f| f as i64))
        .unwrap_or(0);
    // A mirror reporting seconds ("268") would otherwise land ~4 minutes off
    // and be rejected by the duration guard. Under 10_000 is a duration in
    // seconds, not milliseconds, for any real song.
    let dur_ms = if raw > 0 && raw < 10_000 { raw * 1000 } else { raw };

    let dur_delta = if q.wanted_ms > 0 && dur_ms > 0 {
        (dur_ms - q.wanted_ms as i64).abs()
    } else {
        0
    };
    // The guard is a tie-breaker against live cuts and lyric videos, not a
    // reason to refuse an exact title+artist. Spotify and the catalogue
    // disagree by tens of seconds on remasters and film edits, and a wrong
    // duration from the caller used to reject every candidate outright.
    let title_exact = similarity(&normalise(q.wanted_title), &normalise(title)) >= 1.0;
    let artist_ok = q.wanted_artist.is_empty()
        || similarity(&normalise(q.wanted_artist), &normalise(&artists)) > 0.0;
    let guard = if title_exact && artist_ok {
        EXACT_MATCH_DURATION_GUARD_MS
    } else {
        DURATION_GUARD_MS
    };
    if q.wanted_ms > 0 && dur_ms > 0 && dur_delta > guard {
        return None;
    }

    // Version tokens: a candidate must only carry the ones the query asked for.
    for tok in version_tokens(title) {
        if !q.allowed_tokens.contains(&tok) {
            return None;
        }
    }

    // ISRC is the primary key. A mismatch is a different recording outright.
    let isrc_match = if !q.wanted_isrc.is_empty() && !isrc.is_empty() {
        if q.wanted_isrc != isrc {
            return None;
        }
        true
    } else {
        false
    };

    Some(Score {
        isrc_match,
        artist_score: similarity(&normalise(q.wanted_artist), &normalise(&artists)),
        title_score: similarity(&normalise(q.wanted_title), &normalise(title)),
        bit_depth: bit_depth(t),
        dur_delta,
    })
}

/// The candidate's FLAC bit depth, or [`DEFAULT_BIT_DEPTH`] when unreported.
fn bit_depth(t: &serde_json::Value) -> u8 {
    for key in ["bitDepth", "bit_depth"] {
        if let Some(v) = t.get(key).and_then(|v| v.as_u64()) {
            if (16..=32).contains(&v) {
                return v as u8;
            }
        }
    }
    DEFAULT_BIT_DEPTH
}

/// Uppercase alphanumerics only, so `in-b1-17-00001` matches `INB1170000 1`.
fn normalise_isrc(s: &str) -> String {
    s.chars()
        .filter(|c| c.is_ascii_alphanumeric())
        .map(|c| c.to_ascii_uppercase())
        .collect()
}

/// Version tokens a string carries, as normalised word tokens.
fn version_tokens(s: &str) -> Vec<String> {
    normalise(s)
        .split_whitespace()
        .filter(|w| VERSION_TOKENS.contains(&w))
        .map(String::from)
        .collect()
}

fn normalise(s: &str) -> String {
    s.to_lowercase()
        .chars()
        .map(|c| if keep_char(c) { c } else { ' ' })
        .collect::<String>()
        .split_whitespace()
        .collect::<Vec<_>>()
        .join(" ")
}

/// Keep combining marks (Devanagari vowel signs, Arabic diacritics, Latin
/// combining accents): `is_alphanumeric` is false for Mn/Mc, so normalising
/// shattered Hindi/Arabic titles into consonant soup.
fn keep_char(c: char) -> bool {
    c.is_alphanumeric()
        || ('\u{0300}'..='\u{036F}').contains(&c)
        || ('\u{0900}'..='\u{097F}').contains(&c)
        || ('\u{0600}'..='\u{06FF}').contains(&c)
}

/// Token-overlap score in 0.0..=1.0. Enough to rank candidates, no new dependency.
///
/// The wanted side is the query (short); the candidate side is the mirror title
/// (long, often with "(From Movie)" / "- Remastered" suffixes). Scoring against
/// `max(len)` punishes the candidate for extra tokens it cannot help: "Kesariya
/// (From Brahmastra)" vs "Kesariya" scored 1/3 = 0.33 and was rejected. Real
/// film songs carry those suffixes, so the denominator is the WANTED length:
/// every wanted token found is a full match, and extra candidate tokens are
/// ignored. The other direction (candidate shorter than wanted) still uses the
/// wanted length, so a missing token cannot score 1.0.
fn similarity(a: &str, b: &str) -> f64 {
    if a.is_empty() || b.is_empty() {
        return 0.0;
    }
    if a == b {
        return 1.0;
    }
    let aw: Vec<&str> = a.split_whitespace().collect();
    let bw: Vec<&str> = b.split_whitespace().collect();
    let mut hits = 0usize;
    for w in &aw {
        if bw.iter().any(|x| x == w) {
            hits += 1;
        }
    }
    // `a` is the wanted side in every call (title/artist of the request);
    // `b` is the candidate. Extra candidate tokens must not dilute the score.
    hits as f64 / aw.len() as f64
}

#[cfg(test)]
mod tests {
    use super::*;

    fn q<'a>(
        _query: &'a str,
        ms: u32,
        artist: &'a str,
        title: &'a str,
        isrc: &'a str,
        allowed: &'a [String],
    ) -> Query<'a> {
        Query {
            wanted_ms: ms,
            wanted_artist: artist,
            wanted_title: title,
            wanted_isrc: isrc,
            allowed_tokens: allowed,
        }
    }

    /// A search result carrying the fields Monochrome actually returns.
    fn track(
        title: &str,
        artists: &[&str],
        dur_ms: i64,
        isrc: &str,
        playable: bool,
        bit_depth: u8,
    ) -> serde_json::Value {
        serde_json::json!({
            "id": "id-1",
            "title": title,
            "artistNames": artists,
            "duration": dur_ms,
            "isrc": isrc,
            "playable": playable,
            "bitDepth": bit_depth,
        })
    }

    fn no_allowed() -> Vec<String> {
        Vec::new()
    }

    #[test]
    fn exact_match_scores_one() {
        assert_eq!(similarity("kesariya", "kesariya"), 1.0);
    }

    #[test]
    fn partial_match_is_between() {
        let s = similarity("kesariya arijit singh", "kesariya");
        assert!(s > 0.0 && s < 1.0, "got {s}");
    }

    #[test]
    fn unrelated_scores_zero() {
        assert_eq!(similarity("abc", "xyz"), 0.0);
    }

    #[test]
    fn normalise_strips_punctuation() {
        assert_eq!(normalise("Starboy (feat. Daft Punk)"), "starboy feat daft punk");
    }

    /// "(From Movie)" suffixes must not kill an exact title match (FN-1).
    #[test]
    fn from_movie_suffix_does_not_reject() {
        let t = track("Kesariya (From Brahmastra)", &["Arijit Singh"], 268_000, "", true, 24);
        let none = no_allowed();
        let qq = q("kesariya", 268_000, "Arijit Singh", "Kesariya", "", &none);
        let s = candidate_score(&t, &qq).expect("movie-suffixed title must match");
        assert!(s.title_score >= 0.5, "title_score {}", s.title_score);
    }

    /// The score is asymmetric on purpose: the WANTED side is the denominator.
    /// A candidate that carries every wanted token scores 1.0 however many
    /// extra tokens it has; a candidate missing one cannot.
    #[test]
    fn score_is_wanted_side_denominator() {
        assert_eq!(similarity("kesariya", "kesariya from brahmastra"), 1.0);
        assert_eq!(similarity("kesariya brahma", "kesariya"), 0.5);
        assert_eq!(similarity("kesariya", "kesariya"), 1.0);
    }

    #[test]
    fn isrc_mismatch_is_rejected() {
        // Same name, different recording: only the ISRC knows that.
        let t = track("Kesariya", &["Arijit Singh"], 268_000, "INB122100001", true, 24);
        let none = no_allowed();
        let qq = q("kesariya", 268_000, "Arijit Singh", "Kesariya", "INB122199999", &none);
        assert!(candidate_score(&t, &qq).is_none());
    }

    #[test]
    fn isrc_is_not_outranked_by_bit_depth() {
        // Same name and artist, different recording: only the ISRC knows which
        // one was asked for, so the non-matching 24-bit cut is not even a
        // candidate and the 16-bit matching one wins.
        let matching = track("Kesariya", &["Arijit Singh"], 268_000, "INB122100002", true, 16);
        let other = track("Kesariya", &["Arijit Singh"], 268_000, "INB122100001", true, 24);
        let none = no_allowed();
        let qq = q("kesariya", 268_000, "Arijit Singh", "Kesariya", "INB122100002", &none);

        let sm = candidate_score(&matching, &qq).expect("matching candidate");
        assert!(sm.isrc_match);
        assert_eq!(sm.bit_depth, 16);

        let so = candidate_score(&other, &qq);
        assert!(so.is_none(), "a different ISRC is a different recording");
    }

    #[test]
    fn isrc_without_query_or_candidate_falls_back() {
        // Neither side has one: fuzzy matching still runs.
        let t = track("Kesariya", &["Arijit Singh"], 268_000, "", true, 24);
        let none = no_allowed();
        let qq = q("kesariya", 268_000, "Arijit Singh", "Kesariya", "", &none);
        let s = candidate_score(&t, &qq).expect("candidate");
        assert!(!s.isrc_match);
        assert_eq!(s.artist_score, 1.0);
        assert_eq!(s.title_score, 1.0);
    }

    #[test]
    fn duration_drift_within_eight_seconds_is_accepted() {
        let t = track("Kesariya", &["Arijit Singh"], 268_000, "", true, 24);
        let none = no_allowed();
        let qq = q("kesariya", 260_500, "Arijit Singh", "Kesariya", "", &none);
        assert!(candidate_score(&t, &qq).is_some());
    }

    #[test]
    fn duration_guard_scales_with_match_quality() {
        // An exact title + artist match tolerates a big drift (remasters, film
        // edits, wrong caller metadata). A loose match does not.
        let t = track("Kesariya", &["Arijit Singh"], 268_000, "", true, 24);
        let none = no_allowed();

        let exact = q("kesariya", 230_000, "Arijit Singh", "Kesariya", "", &none);
        assert!(
            candidate_score(&t, &exact).is_some(),
            "exact title match must survive a 38 s drift"
        );

        // Past the exact-match allowance it is still rejected.
        let too_far = q("kesariya", 100_000, "Arijit Singh", "Kesariya", "", &none);
        assert!(candidate_score(&t, &too_far).is_none());

        // A non-exact title (one wanted token missing) keeps the tight 30 s
        // guard, so the same drift is rejected.
        let loose = q("kesariya", 230_000, "Arijit Singh", "Kesariya Brahma", "", &none);
        assert!(
            candidate_score(&t, &loose).is_none(),
            "a partial title match must not get the exact-match allowance"
        );
    }

    #[test]
    fn live_cut_is_rejected_unless_asked_for() {
        let t = track("Kesariya (Live)", &["Arijit Singh"], 268_000, "", true, 24);
        let none = no_allowed();
        let qq = q("kesariya", 268_000, "Arijit Singh", "Kesariya", "", &none);
        assert!(candidate_score(&t, &qq).is_none());
    }

    #[test]
    fn remix_is_rejected_unless_asked_for() {
        let t = track("Kesariya (Remix)", &["Arijit Singh"], 268_000, "", true, 24);
        let none = no_allowed();
        let qq = q("kesariya", 268_000, "Arijit Singh", "Kesariya", "", &none);
        assert!(candidate_score(&t, &qq).is_none());
    }

    #[test]
    fn every_version_token_is_detected() {
        let none = no_allowed();
        for tok in VERSION_TOKENS {
            let title = format!("Kesariya ({tok})");
            let t = track(&title, &["Arijit Singh"], 268_000, "", true, 24);
            let qq = q("kesariya", 268_000, "Arijit Singh", "Kesariya", "", &none);
            assert!(candidate_score(&t, &qq).is_none(), "{tok} was not rejected");
        }
    }

    #[test]
    fn requested_version_token_is_allowed() {
        let t = track("Kesariya (Remix)", &["Arijit Singh"], 268_000, "", true, 24);
        let allowed = version_tokens("kesariya remix");
        let qq = q(
            "kesariya remix",
            268_000,
            "Arijit Singh",
            "Kesariya (Remix)",
            "",
            &allowed,
        );
        assert!(candidate_score(&t, &qq).is_some());
    }

    #[test]
    fn version_token_inside_a_word_is_not_a_token() {
        // "deliver" contains "live"; only whole words count.
        let t = track("Deliver", &["Arijit Singh"], 268_000, "", true, 24);
        let none = no_allowed();
        let qq = q("deliver", 268_000, "Arijit Singh", "Deliver", "", &none);
        assert!(candidate_score(&t, &qq).is_some());
    }

    #[test]
    fn artist_match_outranks_bit_depth() {
        // The 16-bit cut is by the right artist; the 24-bit one is not.
        let right = track("Kesariya", &["Arijit Singh"], 268_000, "", true, 16);
        let wrong = track("Kesariya", &["Pritam"], 268_000, "", true, 24);
        let none = no_allowed();
        let qq = q("kesariya", 268_000, "Arijit Singh", "Kesariya", "", &none);
        let sr = candidate_score(&right, &qq).unwrap();
        let sw = candidate_score(&wrong, &qq).unwrap();
        assert!(sr.artist_score > sw.artist_score);
        assert!(sr.bit_depth < sw.bit_depth);
        assert!(sr.better_than(&sw));
    }

    #[test]
    fn unplayable_is_rejected() {
        let t = track("Kesariya", &["Arijit Singh"], 268_000, "", false, 24);
        let none = no_allowed();
        let qq = q("kesariya", 268_000, "Arijit Singh", "Kesariya", "", &none);
        assert!(candidate_score(&t, &qq).is_none());
    }

    #[test]
    fn bit_depth_defaults_when_unreported() {
        let t = serde_json::json!({"id": "x", "title": "Kesariya", "artistNames": ["Arijit Singh"]});
        assert_eq!(bit_depth(&t), DEFAULT_BIT_DEPTH);
    }

    #[test]
    fn isrc_normalises_punctuation_and_case() {
        assert_eq!(normalise_isrc("in-b1 22-100001"), normalise_isrc("INB122100001"));
    }

    #[test]
    fn partial_artist_still_beats_title_only() {
        let a = track("Kesariya", &["Arijit Singh, Pritam"], 268_000, "", true, 24);
        let b = track("Kesariya", &["Someone Else"], 268_000, "", true, 24);
        let none = no_allowed();
        let qq = q("kesariya", 268_000, "Arijit Singh", "Kesariya", "", &none);
        let sa = candidate_score(&a, &qq).unwrap();
        let sb = candidate_score(&b, &qq).unwrap();
        assert!(sa.better_than(&sb));
    }

    #[test]
    fn empty_tracks_array_returns_none() {
        // A well-formed response with no results is a miss, not a panic.
        let items: Vec<serde_json::Value> = Vec::new();
        let none = no_allowed();
        let qq = q("kesariya", 268_000, "Arijit Singh", "Kesariya", "", &none);
        assert!(best_from_tracks(&items, "https://mirror", &qq).is_none());
    }
}
