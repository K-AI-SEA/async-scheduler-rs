//! Cron: five fields, or six with leading seconds, in UTC. Day-of-month and day-of-week must both match, as in the
//! .NET service.
use anyhow::{Context, Result, ensure};
use chrono::{DateTime, Utc};
use croner::parser::{CronParser, Seconds, Year};

/// The first time after `after`, in Unix milliseconds.
pub fn next(cron: &str, after: i64) -> Result<i64> {
    ensure!(matches!(cron.split_whitespace().count(), 5 | 6), "cron must have 5 fields, or 6 with leading seconds");
    let parser = CronParser::builder().seconds(Seconds::Optional).year(Year::Disallowed).dom_and_dow(true).build();
    let after: DateTime<Utc> = DateTime::from_timestamp_millis(after).context("time out of range")?;
    Ok(parser.parse(cron)?.find_next_occurrence(&after, false)?.timestamp_millis())
}

#[cfg(test)]
mod tests {
    fn next(cron: &str, after: &str) -> String {
        let after = after.parse::<chrono::DateTime<chrono::Utc>>().unwrap().timestamp_millis();
        crate::store::iso_time(super::next(cron, after).unwrap()).unwrap()
    }

    #[test]
    fn next_times() {
        assert_eq!(next("0 2 * * *", "2026-12-26T02:00:00Z"), "2026-12-27T02:00:00.000Z");
        assert_eq!(next("*/10 * * * * *", "2026-12-26T00:00:09.999Z"), "2026-12-26T00:00:10.000Z");
        assert_eq!(next("*/2 * * * * *", "2026-12-26T00:00:02.001Z"), "2026-12-26T00:00:04.000Z");
        assert_eq!(next("0 0 13 * 5", "2026-12-26T00:00:00Z"), "2027-08-13T00:00:00.000Z"); // Friday the 13th
    }

    #[test]
    fn bad_patterns_are_errors() {
        for bad in ["", "* * *", "61 * * * *", "* * * * * * *", "nope"] {
            assert!(super::next(bad, 0).is_err(), "{bad}");
        }
    }
}
