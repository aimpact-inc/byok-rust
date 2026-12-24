//! The cases of the TypeScript SDK at ed772a78e, `routine-cases.ts` of `packages/protocol`.
#![allow(clippy::unwrap_used)]

use byok_host::schedule::{Fields, Schedule, Unfit};
use jiff::Timestamp;
use serde_json::{Value, json};

/// A schedule, a time, and the first time after it.
#[rustfmt::skip]
const TIMES: &[(&str, &str, &str)] = &[
    // The clocks skip the time, or repeat it.
    (r#"{"minute":30,"hour":2,"tz":"America/New_York"}"#, "2026-03-07T17:00:00Z", "2026-03-08T07:30:00Z"),
    (r#"{"minute":30,"hour":2,"tz":"America/New_York"}"#, "2026-03-08T07:30:00Z", "2026-03-09T06:30:00Z"),
    (r#"{"minute":0,"hour":2,"tz":"America/New_York"}"#, "2026-03-08T06:45:00Z", "2026-03-08T07:00:00Z"),
    (r#"{"minute":0,"hour":3,"tz":"America/New_York"}"#, "2026-03-08T06:45:00Z", "2026-03-08T07:00:00Z"),
    (r#"{"minute":30,"hour":1,"tz":"America/New_York"}"#, "2026-10-31T16:00:00Z", "2026-11-01T05:30:00Z"),
    (r#"{"minute":30,"hour":1,"tz":"America/New_York"}"#, "2026-11-01T05:30:00Z", "2026-11-02T06:30:00Z"),
    (r#"{"minute":0,"hour":1,"tz":"America/New_York"}"#, "2026-11-01T04:30:00Z", "2026-11-01T05:00:00Z"),
    (r#"{"minute":30,"hour":1,"tz":"Europe/London"}"#, "2026-03-28T12:00:00Z", "2026-03-29T01:30:00Z"),
    (r#"{"minute":30,"hour":2,"tz":"Australia/Sydney"}"#, "2026-10-03T00:00:00Z", "2026-10-03T16:30:00Z"),
    (r#"{"minute":15,"hour":2,"tz":"Australia/Lord_Howe"}"#, "2026-10-03T00:00:00Z", "2026-10-03T15:45:00Z"),
    // Samoa had no December 30.
    (r#"{"minute":0,"hour":12,"tz":"Pacific/Apia"}"#, "2011-12-29T23:00:00Z", "2011-12-30T22:00:00Z"),
    (r#"{"minute":0,"hour":9,"tz":"Asia/Kathmandu"}"#, "2026-10-18T00:00:00Z", "2026-10-18T03:15:00Z"),
    // Days that some months do not have.
    (r#"{"minute":0,"hour":9,"dayOfMonth":31,"tz":"UTC"}"#, "2026-04-01T00:00:00Z", "2026-05-31T09:00:00Z"),
    (r#"{"minute":0,"hour":9,"dayOfMonth":31,"tz":"UTC"}"#, "2026-05-31T09:00:00Z", "2026-07-31T09:00:00Z"),
    (r#"{"minute":0,"hour":0,"dayOfMonth":29,"tz":"UTC"}"#, "2028-02-01T00:00:00Z", "2028-02-29T00:00:00Z"),
    (r#"{"minute":0,"hour":0,"dayOfMonth":29,"tz":"UTC"}"#, "2027-02-01T00:00:00Z", "2027-03-29T00:00:00Z"),
    (r#"{"minute":0,"hour":9,"dayOfMonth":31,"month":12,"tz":"UTC"}"#, "2026-12-31T09:00:00Z", "2027-12-31T09:00:00Z"),
    (r#"{"minute":0,"hour":0,"dayOfMonth":1,"month":1,"tz":"UTC"}"#, "2028-01-01T00:00:00.001Z", "2029-01-01T00:00:00Z"),
    (r#"{"minute":0,"hour":9,"daysOfWeek":["sun"],"tz":"UTC"}"#, "2026-10-18T10:00:00Z", "2026-10-25T09:00:00Z"),
    (r#"{"minute":0,"hour":9,"daysOfWeek":["mon","wed","fri"],"tz":"UTC"}"#, "2026-10-20T10:00:00Z", "2026-10-21T09:00:00Z"),
    (r#"{"minute":0,"hour":9,"daysOfWeek":["mon","tue","wed","thu","fri"],"tz":"Asia/Shanghai"}"#, "2026-10-17T10:00:00Z", "2026-10-19T01:00:00Z"),
    // Not of TS: the day before has no time in milliseconds since 1970.
    (r#"{"minute":0,"hour":9,"tz":"UTC"}"#, "1970-01-01T00:00:00Z", "1970-01-01T09:00:00Z"),
];

#[test]
fn the_next_time_is_the_one_of_the_typescript_sdk() {
    let millis = |text: &str| {
        let at: Timestamp = text.parse().unwrap();
        u64::try_from(at.as_millisecond()).unwrap()
    };
    for (schedule, now, next) in TIMES {
        let schedule: Schedule = serde_json::from_str(schedule).unwrap();
        let found = schedule.next(millis(now));
        assert_eq!(found, Some(millis(next)), "{schedule:?}");
        let text = serde_json::to_string(&schedule).unwrap();
        assert_eq!(serde_json::from_str::<Schedule>(&text).unwrap(), schedule);
    }
}

#[test]
fn what_is_no_schedule_is_refused() {
    let with = |change: Value| {
        let mut schedule = json!({"minute": 0, "hour": 9, "tz": "UTC"});
        let all = schedule.as_object_mut().unwrap();
        all.extend(change.as_object().unwrap().clone());
        schedule
    };
    let week = json!(["mon", "tue", "wed", "thu", "fri", "sat", "sun"]);
    for fits in [
        json!({}),
        json!({"minute": 59, "hour": 23}),
        json!({"minute": 0.0, "hour": 9.0}),
        json!({"dayOfMonth": 28.0, "month": 2.0}),
        json!({"daysOfWeek": ["mon"]}),
        json!({"daysOfWeek": week}),
        json!({"dayOfMonth": 31}),
        json!({"dayOfMonth": 31, "month": 5}),
        json!({"dayOfMonth": 28, "month": 2}),
        json!({"tz": "America/Argentina/Buenos_Aires"}),
        json!({"tz": "Etc/GMT+5"}),
        json!({"tz": "US/Eastern"}),
        json!({"tz": "Asia/Calcutta"}),
        json!({"tz": "GMT"}),
    ] {
        let read = serde_json::from_value::<Schedule>(with(fits.clone()));
        assert!(read.is_ok(), "{fits}: {read:?}");
    }
    for unfit in [
        json!({"minute": 60}),
        json!({"minute": -1}),
        json!({"minute": 1.5}),
        json!({"minute": "5"}),
        json!({"hour": 24}),
        json!({"hour": null}),
        json!({"minute": 1e30}),
        json!({"daysOfWeek": null}),
        json!({"dayOfMonth": null}),
        json!({"dayOfMonth": 1, "month": null}),
        json!({"dayOfMonth": 0}),
        json!({"dayOfMonth": 32}),
        json!({"dayOfMonth": 1, "month": 13}),
        json!({"month": 3}),
        json!({"daysOfWeek": ["mon"], "dayOfMonth": 1}),
        json!({"daysOfWeek": []}),
        json!({"daysOfWeek": ["fri", "fri"]}),
        json!({"daysOfWeek": ["MON"]}),
        json!({"daysOfWeek": [1]}),
        json!({"cron": "0 9 * * *"}),
    ] {
        let read = serde_json::from_value::<Schedule>(with(unfit.clone()));
        assert!(read.is_err(), "{unfit}");
    }
    let why = |change| {
        let fields: Fields = serde_json::from_value(with(change)).unwrap();
        Schedule::try_from(fields).unwrap_err()
    };
    for (day, month) in [(30, 2), (31, 2), (31, 4), (31, 6), (31, 9), (31, 11)] {
        let date = json!({"dayOfMonth": day, "month": month});
        assert_eq!(why(date), Unfit::Never);
    }
    assert_eq!(why(json!({"dayOfMonth": 29, "month": 2})), Unfit::TooRare);
    let zones = [
        "+08:00",
        "UTC+8",
        "Mars/Phobos",
        "",
        "Asia/Shanghai ",
        "Etc/Unknown",
        "Factory",
    ];
    for zone in zones {
        assert_eq!(why(json!({"tz": zone})), Unfit::Zone(zone.into()));
    }
}
