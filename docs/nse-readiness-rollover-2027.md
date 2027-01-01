# NSE CM readiness calendar: January 2027 rollover

## Incident and observed source

On 2027-01-01 IST, five scheduled readiness runs rejected the calendar/session
before examining data, returning ready=false and recover=false. The latest
[readiness run](https://github.com/MITRASeries-LABS/investMITRA/actions/runs/53115564781)
was 14:22 IST. Main was 18e39cbba337f8e13af85029c2891078f12bb32b.

At 15:11 IST on the same date, the existing public
[NSE trading holiday API](https://www.nseindia.com/api/holiday-master?type=trading)
redirected to https://www.nseindia.in/api/holiday-master?type=trading and
returned 19 capital-market (CM) holiday rows, **all in 2027, none in 2026**.
The [equities holiday page](https://www.nseindia.in/resources/exchange-communication-holidays)
also offered 2027 only. The 19 dates match the official
[NSE/CMTR/78111 circular dated 22 December 2026](https://nsearchives.nseindia.com/content/circulars/CMTR78111.pdf).
The old code requires previous-year coverage when the five-session lookback
crosses the year boundary. This is why the present API payload cannot satisfy
that guard. The exact runner response was not saved in the failed jobs.

## Historical proof: only 24–31 December 2026

[NSE CM annual holidays circular CMTR71775](https://archives.nseindia.com/content/circulars/CMTR71775.pdf)
identifies December 25 as a trading holiday. [CMTR78194](https://archives.nseindia.com/content/circulars/CMTR78194.pdf)
identifies December 26 as a mock session (not financially settled and not a
regular session), and December 27 is Sunday.

For each of the other five days we downloaded and inspected the date and
nonzero trade count in the official [NSE All Reports → Capital Market →
Equities & SME → Archives → CM - Market Activity Report](https://www.nseindia.in/all-reports#cr_equity_archives)
on 1 January 2027. The archive reports establish positive evidence that
these sessions took place; we do not derive this from an absence of a
holiday record or from our pipeline's database.

| Session | Number of trades | Download SHA-256 |
|---|---:|---|
| 2026-12-24 | 34553559 | 92cdcc85e56ceb62b96573ea5497fcdf694d71a20432164b431857716676997c |
| 2026-12-28 | 33754300 | d18f131b0290d43c37d9b09c47fec607f57a9cd5a41327c70f656ed8ddd7c5b6 |
| 2026-12-29 | 33190372 | c5697a203b5df0ee29bb43ad9d7517ce4a922b1e89ed21c801750e7bdd8062ac |
| 2026-12-30 | 46377544 | d04413e0934ff812dda20bf04c57e3cd142700557588ffe0947116db6c5d0c61 |
| 2026-12-31 | 33972033 | 85d846f735450b9879e3fef31b69137cde3c6c7de4deda212f2b10970df06d28 |

## Review-only correction

- The current-year live API remains mandatory. For 2027, all 19 dates
  in CMTR78111 must be present; additional API holidays are honored. A
  removal/correction requires review rather than trusting incomplete data.
- For 2027 readiness only, explicit historical statuses for December 24–31
  may be consulted. No entire previous-year coverage is inferred from a
  single holiday. A contradictory API historic holiday, an earlier date,
  a longer lookback extending before the verified window, malformed data,
  missing current-year coverage, and an unreviewed subsequent rollover still
  refuse. There is no weekday-only fallback.
- This supplies the correct December 31 completed session and December 24,
  28, 29, 30, 31 five-session lookback on Jan 1 before 18:00 IST. After the
  existing cutoff the normal Jan 1 session is selected. An explicit date
  still has to be completed and have its own five verified sessions.
- Both data-preparation entry points use the same bounded calendar class.
  No shared signal_runtime or startup/session behavior, trading code,
  broker, readiness receipt validation, data freshness, automatic recovery
  cutoff, or workflow wiring is changed. This does not start the engine.
- Before the next calendar year, re-review the official current-year CM
  circular and positively confirm the necessary prior-year session archive.
  Do not widen the fixed window without that evidence.

Testing is offline and uses mocked API/inspection, no real broker, cloud
database or producer runs. Opening a review PR is not a deployment or
approval to resume any trading workflow.
