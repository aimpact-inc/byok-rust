//! When something that repeats comes due: one local time on some days.

use jiff::civil::{Date, Weekday as Day};
use jiff::tz::{TimeZone, TimeZoneDatabase};
use jiff::{Timestamp, ToSpan as _};
use serde::de::Error as _;
use serde::{Deserialize, Deserializer, Serialize};
use std::hash::{Hash, Hasher};

/// Two yearly dates can be 366 days and a change of the clocks apart.
const DAYS_AHEAD: i64 = 368;

/// One local time on some days, in one time zone.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(try_from = "Fields", into = "Fields")]
pub struct Schedule {
    fields: Fields,
    zone: TimeZone,
}

/// A schedule as a person or a model writes it. Without a day it is every day.
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct Fields {
    #[serde(deserialize_with = "whole")]
    pub minute: i8,
    #[serde(deserialize_with = "whole")]
    pub hour: i8,
    /// Not together with [`Self::day_of_month`].
    #[serde(
        default,
        deserialize_with = "present",
        skip_serializing_if = "Option::is_none"
    )]
    pub days_of_week: Option<Vec<Weekday>>,
    /// Months without this day are left out.
    #[serde(
        default,
        deserialize_with = "some_whole",
        skip_serializing_if = "Option::is_none"
    )]
    pub day_of_month: Option<i8>,
    /// Only with [`Self::day_of_month`]. Then it is once a year.
    #[serde(
        default,
        deserialize_with = "some_whole",
        skip_serializing_if = "Option::is_none"
    )]
    pub month: Option<i8>,
    /// The IANA name of a time zone, such as `Asia/Shanghai`.
    pub tz: String,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Weekday {
    Mon,
    Tue,
    Wed,
    Thu,
    Fri,
    Sat,
    Sun,
}

/// JSON has one kind of number, so 9.0 is the hour 9.
fn whole<'de, D: Deserializer<'de>>(from: D) -> Result<i8, D::Error> {
    let number = f64::deserialize(from)?;
    // The range is checked with the other rules, and what does not fit is outside of every range.
    if number.fract() == 0.0 && number.abs() <= f64::from(i8::MAX) {
        Ok(number as i8)
    } else {
        Err(D::Error::custom("it must be a small integer"))
    }
}

fn some_whole<'de, D: Deserializer<'de>>(from: D) -> Result<Option<i8>, D::Error> {
    whole(from).map(Some)
}

/// A field can be left out, and `null` is no value.
fn present<'de, D: Deserializer<'de>, T: Deserialize<'de>>(from: D) -> Result<Option<T>, D::Error> {
    T::deserialize(from).map(Some)
}

/// Why something is no schedule. Its text tells whoever wrote it what to change.
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub enum Unfit {
    #[error("{0}")]
    Field(&'static str),
    #[error("this month never has this day")]
    Never,
    #[error("February 29 can be 8 years away")]
    TooRare,
    #[error("{0:?} is no name of an IANA time zone")]
    Zone(String),
}

impl TryFrom<Fields> for Schedule {
    type Error = Unfit;

    fn try_from(fields: Fields) -> Result<Self, Unfit> {
        if !(0..60).contains(&fields.minute) {
            return Err(Unfit::Field("minute must be 0 to 59"));
        }
        if !(0..24).contains(&fields.hour) {
            return Err(Unfit::Field("hour must be 0 to 23"));
        }
        if let Some(days) = &fields.days_of_week {
            if fields.day_of_month.is_some() {
                let why = "daysOfWeek and dayOfMonth cannot stand together";
                return Err(Unfit::Field(why));
            }
            let is_repeated = (1..days.len()).any(|at| days[..at].contains(&days[at]));
            if days.is_empty() || is_repeated {
                return Err(Unfit::Field("daysOfWeek must have each of its days once"));
            }
        }
        match (fields.month, fields.day_of_month) {
            (None, None) => {}
            (Some(_), None) => return Err(Unfit::Field("month needs dayOfMonth")),
            (_, Some(day)) if !(1..=31).contains(&day) => {
                return Err(Unfit::Field("dayOfMonth must be 1 to 31"));
            }
            (None, Some(_)) => {}
            (Some(2), Some(29)) => return Err(Unfit::TooRare),
            (Some(month), Some(day)) => {
                // A year without February 29.
                let first = Date::new(2001, month, 1);
                let first = first.map_err(|_| Unfit::Field("month must be 1 to 12"))?;
                if day > first.days_in_month() {
                    return Err(Unfit::Never);
                }
            }
        }
        let zone = TimeZoneDatabase::bundled().get(&fields.tz);
        // `Etc/Unknown` and `Factory` are names that stand for no zone.
        let zone = zone.ok().filter(|zone| !zone.is_unknown());
        let zone = zone.filter(|_| !fields.tz.eq_ignore_ascii_case("Factory"));
        let zone = zone.ok_or_else(|| Unfit::Zone(fields.tz.clone()))?;
        Ok(Self { fields, zone })
    }
}

impl Hash for Schedule {
    /// The zone follows from the fields.
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.fields.hash(state);
    }
}

impl From<Schedule> for Fields {
    fn from(schedule: Schedule) -> Self {
        schedule.fields
    }
}

impl Schedule {
    pub fn fields(&self) -> &Fields {
        &self.fields
    }

    /// The first time after `now`, both in milliseconds since 1970. A local time that the clocks
    /// skip comes later by as much as they skip, and one that they repeat counts once, the first
    /// time. `None` only at the end of the calendar.
    pub fn next(&self, now: u64) -> Option<u64> {
        let at = Timestamp::from_millisecond(i64::try_from(now).ok()?).ok()?;
        let today = self.zone.to_datetime(at).date();
        let mut first = None;
        // When the clocks skipped a whole day, the time of the day before can still come.
        let mut ahead: i64 = -1;
        while ahead <= DAYS_AHEAD {
            let date = today.checked_add(ahead.days()).ok()?;
            if let Some(day) = self.fields.day_of_month {
                // A month has at most one candidate. Skip directly to it, or to the
                // first of the next month when this one cannot contribute.
                let last = date.days_in_month();
                let month = self.fields.month.is_none_or(|m| m == date.month());
                if month && day > date.day() && day <= last {
                    ahead += i64::from(day - date.day());
                    continue;
                }
                ahead += i64::from(last - date.day() + 1);
                if !month || day != date.day() {
                    continue;
                }
            } else {
                ahead += 1;
                if let Some(days) = &self.fields.days_of_week
                    && !days.iter().any(|day| Day::from(*day) == date.weekday())
                {
                    continue;
                }
            }
            let wanted = date.at(self.fields.hour, self.fields.minute, 0, 0);
            let found = self.zone.to_timestamp(wanted).ok()?;
            // The day before the first of 1970 has no time here.
            let Ok(found_at) = u64::try_from(found.as_millisecond()) else {
                continue;
            };
            if found_at <= now {
                continue;
            }
            first = first.into_iter().chain([found_at]).min();
            // The next day can be earlier only when this time was skipped.
            if self.zone.to_datetime(found) == wanted {
                break;
            }
        }
        first
    }

    /// A time as a person in the zone of the schedule reads it.
    pub fn local(&self, at: u64) -> String {
        let at = i64::try_from(at).map(Timestamp::from_millisecond);
        let Ok(Ok(at)) = at else {
            return "an unknown time".into();
        };
        let local = self.zone.to_datetime(at).strftime("%Y-%m-%d %H:%M");
        format!("{local} {}", self.fields.tz)
    }
}

impl From<Weekday> for Day {
    fn from(day: Weekday) -> Self {
        match day {
            Weekday::Mon => Self::Monday,
            Weekday::Tue => Self::Tuesday,
            Weekday::Wed => Self::Wednesday,
            Weekday::Thu => Self::Thursday,
            Weekday::Fri => Self::Friday,
            Weekday::Sat => Self::Saturday,
            Weekday::Sun => Self::Sunday,
        }
    }
}
