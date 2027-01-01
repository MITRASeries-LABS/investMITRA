"""Offline coverage for overnight orchestration, receipts and early failure reports."""
import contextlib
from datetime import date, datetime
import io
import json
import os
from pathlib import Path
import sys
from types import SimpleNamespace
import unittest
from unittest.mock import MagicMock, Mock, patch
import yaml

sys.path.insert(0, str(Path(__file__).parent/'scripts'))
import pipeline_readiness as readiness
import pipeline_readiness_report as report
from pipeline_date import IST

DAY = date(2026, 9, 24)
HOLIDAYS = {date(2026, 1, 26), date(2026, 9, 23)}
ROOT = Path(__file__).parent


class OvernightReadinessTests(unittest.TestCase):
    def test_evening_and_delayed_next_morning_resolve_same_session(self):
        for now in (datetime(2026,9,24,20,37,tzinfo=IST),datetime(2026,9,25,4,7,tzinfo=IST)):
            self.assertEqual(readiness.completed_session(now,HOLIDAYS),DAY)

    def test_holiday_uses_preceding_session_without_bypass(self):
        self.assertEqual(readiness.completed_session(datetime(2026,9,24,4,tzinfo=IST),HOLIDAYS),date(2026,9,22))

    def test_monday_morning_uses_friday(self):
        self.assertEqual(readiness.completed_session(datetime(2026,9,28,4,tzinfo=IST),HOLIDAYS),date(2026,9,25))

    def test_missing_calendar_year_rejected(self):
        with self.assertRaises(ValueError): readiness.completed_session(datetime(2027,1,5,4,tzinfo=IST),HOLIDAYS)
        with self.assertRaises(ValueError): readiness.recent_sessions(date(2026,1,2),HOLIDAYS)

    def test_recovery_cutoff_blocks_late_scheduled_jobs(self):
        for hour,minute,allowed in [(4,7,True),(5,59,True),(6,0,False),(7,7,False),(8,30,False),(18,0,True),(23,37,True)]:
            self.assertEqual(readiness.recovery_allowed(datetime(2026,9,25,hour,minute,tzinfo=IST)),allowed)

    def test_recent_sessions_are_ordered_and_skip_holidays(self):
        sessions=readiness.recent_sessions(DAY,HOLIDAYS)
        self.assertEqual(len(sessions),5)
        self.assertEqual(sessions[-1],DAY)
        self.assertEqual(sessions,sorted(sessions))
        self.assertNotIn(date(2026,9,23),sessions)
        self.assertTrue(all(d.weekday()<5 for d in sessions))

    def test_receipt_requires_date_objects_and_database_counts(self):
        objects={'features':'etag-1'};counts={'prices':2400,'scores':4900,'history':50000}
        receipt=dict(version=1,date=str(DAY),objects=objects,counts=counts)
        self.assertTrue(readiness.receipt_matches(receipt,DAY,objects,counts))
        for changed in [None,dict(receipt,date='2026-09-21'),dict(receipt,version=0),dict(receipt,objects={}),dict(receipt,counts={})]:
            self.assertFalse(readiness.receipt_matches(changed,DAY,objects,counts))
        self.assertFalse(readiness.receipt_matches(receipt,DAY,{'features':'changed'},counts))

    def test_missing_output_cannot_generate_fingerprint(self):
        client=Mock();client.get_paginator.return_value.paginate.return_value=[{'Contents':[]}]
        with self.assertRaises(RuntimeError): readiness.lake_fingerprint(client,'bucket','prod',DAY)

    def test_fingerprint_reads_all_four_producer_outputs(self):
        client=Mock()
        client.get_paginator.return_value.paginate.side_effect=lambda **kw:[{'Contents':[{'Key':kw['Prefix']+'file.parquet' if kw['Prefix'].endswith('/') else kw['Prefix'],'ETag':'abc'}]}]
        self.assertEqual(len(readiness.lake_fingerprint(client,'bucket','prod',DAY)),4)

    def inspect_with(self,counts,missing,mark=False,verify_error=None,receipt=None,details=None):
        client=Mock();validator=Mock(side_effect=verify_error)
        with patch.object(readiness,'lake_client',return_value=client), patch.object(readiness,'database_counts',return_value=(counts,missing)), patch.object(readiness,'lake_fingerprint',return_value={'key':'etag'}), patch.object(readiness,'read_receipt',return_value=receipt), patch.dict(sys.modules,{'verify_pipeline_data':SimpleNamespace(verify=validator)}):
            result=readiness.inspect(DAY,[DAY],mark,details=details)
        return result,client,validator

    def test_missing_sessions_request_recovery_not_ready(self):
        result,client,validator=self.inspect_with({'scores':0,'prices':0,'history':0},[DAY])
        self.assertEqual(result,(False,[DAY]));client.put_object.assert_not_called();validator.assert_not_called()

    def test_failed_validation_cannot_publish_receipt(self):
        with self.assertRaises(RuntimeError): self.inspect_with({'scores':10,'prices':10,'history':20000,'signal_ready':True},[],True,RuntimeError('stale'))

    def test_no_receipt_means_rebuild_even_when_dates_look_current(self):
        result,client,validator=self.inspect_with({'scores':10,'prices':10,'history':20000,'signal_ready':True},[])
        self.assertEqual(result,(False,[]));self.assertEqual(validator.call_count,4);client.put_object.assert_not_called()

    def test_success_receipt_written_only_after_validation(self):
        result,client,validator=self.inspect_with({'scores':10,'prices':10,'history':20000,'signal_ready':True},[],True)
        self.assertEqual(result,(True,[]));self.assertEqual(validator.call_count,4)
        receipt=json.loads(client.put_object.call_args.kwargs['Body'])
        self.assertEqual(receipt['date'],str(DAY));self.assertEqual(receipt['objects'],{'key':'etag'})

    def test_manual_finalization_makes_following_check_ready_without_rebuild(self):
        counts={'scores':10,'prices':10,'history':20000,'signal_ready':True}
        result,client,_=self.inspect_with(counts,[],True)
        receipt=json.loads(client.put_object.call_args.kwargs['Body'])
        details={}
        result,client,validator=self.inspect_with(counts,[],receipt=receipt,details=details)
        self.assertEqual(result,(True,[]))
        self.assertIn('receipt matches',details['reason'])
        client.put_object.assert_not_called()
        self.assertEqual(validator.call_count,4)

    def test_manual_finalization_after_cutoff_validates_without_starting_rebuild(self):
        now=datetime(2026,9,25,8,30,tzinfo=IST)
        def inspected(target,sessions,mark=False,details=None):
            self.assertTrue(mark)
            details['reason']='data validated and completion receipt published'
            return True,[]
        with patch.object(readiness,'datetime') as clock,\
                patch.object(readiness,'inspect',side_effect=inspected),\
                patch('signal_runtime.load_nse_holidays',return_value=HOLIDAYS),\
                patch.object(readiness,'output') as output,\
                patch.object(sys,'argv',['pipeline_readiness.py','--date',str(DAY),'--mark-ready','--check-only']):
            clock.now.return_value=now
            readiness.main()
        self.assertEqual(output.call_args.args[0]['ready'],'true')
        self.assertEqual(output.call_args.args[0]['recover'],'false')

    def test_missing_receipt_identified_without_claiming_prices_missing(self):
        details={}
        result,client,_=self.inspect_with({'scores':10,'prices':10,'history':20000,'signal_ready':True},[],details=details)
        self.assertFalse(result[0]); self.assertIn('completion receipt missing',details['reason'])
        self.assertNotIn('missing NSE prices',details['reason'])
        client.put_object.assert_not_called()

    def test_changed_receipt_still_blocks_and_is_not_silently_reissued(self):
        counts={'scores':10,'prices':10,'history':20000,'signal_ready':True}
        receipt=dict(version=1,date=str(DAY),objects={'key':'old'},counts=counts)
        details={}
        result,client,_=self.inspect_with(counts,[],receipt=receipt,details=details)
        self.assertFalse(result[0]);self.assertIn('differs',details['reason'])
        client.put_object.assert_not_called()

    def test_validation_failure_identifies_stage_without_exception_secret(self):
        details={}
        result,client,_=self.inspect_with({'scores':10,'prices':10,'history':20000,'signal_ready':True},[],
            verify_error=RuntimeError('secret-signed-url'),details=details)
        self.assertFalse(result[0]);self.assertIn('prices validation failed',details['reason'])
        self.assertNotIn('secret-signed-url',details['reason']);client.put_object.assert_not_called()

    def test_missing_database_inputs_report_dates_and_coverage(self):
        details={}
        self.inspect_with({'scores':0,'prices':0,'history':0,'signal_ready':False},[DAY],details=details)
        self.assertIn(str(DAY),details['reason']); self.assertIn('dated scores missing',details['reason'])
        self.assertIn('classified NSE',details['reason'])

    def test_manual_success_alert_explains_that_engine_needs_restart(self):
        response=MagicMock();response.__enter__.return_value.read.return_value=b'{"ok":true}'
        with patch.dict(os.environ,{'READY':'true','MORNING':'true','TRADE_DATE':str(DAY),
                'TELEGRAM_BOT_TOKEN':'fixture','TELEGRAM_CHAT_ID':'123','GITHUB_STEP_SUMMARY':''}),\
                patch.object(report,'urlopen',return_value=response) as send,contextlib.redirect_stdout(io.StringIO()):
            report.main()
        message=json.loads(send.call_args.args[0].data)['text']
        self.assertIn('EOD DATA READY',message);self.assertIn('NOT started automatically',message)
        self.assertIn('rerun the paper launcher',message)

    def test_failure_alert_contains_specific_reason(self):
        response=MagicMock();response.__enter__.return_value.read.return_value=b'{"ok":true}'
        with patch.dict(os.environ,{'READY':'false','MORNING':'false','READINESS_REASON':'completion receipt missing',
                'TELEGRAM_BOT_TOKEN':'fixture','TELEGRAM_CHAT_ID':'123','GITHUB_STEP_SUMMARY':''}),\
                patch.object(report,'urlopen',return_value=response) as send,contextlib.redirect_stdout(io.StringIO()):
            with self.assertRaises(SystemExit):report.main()
        self.assertIn('Reason: completion receipt missing',json.loads(send.call_args.args[0].data)['text'])

    def test_database_check_is_readonly_and_requires_each_session(self):
        conn=MagicMock();cur=conn.cursor.return_value.__enter__.return_value
        from market_data_contract import VERSION
        cur.fetchall.side_effect=[[(DAY,2404)],[('A',VERSION,'Energy','SMALL',True,True,70,'Energy',1)]];cur.fetchone.side_effect=[(4900,),(250000,)]
        fake=SimpleNamespace(connect=Mock(return_value=conn))
        with patch.dict(os.environ,{'CC_POSTGRES_URL':'fake'}),patch.dict(sys.modules,{'psycopg2':fake}):
            counts,missing=readiness.database_counts(DAY,[date(2026,9,22),DAY])
        self.assertEqual(missing,[date(2026,9,22)]);self.assertEqual(counts['prices'],2404)
        conn.set_session.assert_called_once_with(readonly=True);conn.close.assert_called_once()

    def test_incomplete_coverage_cannot_publish_receipt(self):
        counts={'scores':344,'prices':2447,'history':20000,'signal_ready':False}
        result,client,validator=self.inspect_with(counts,[])
        self.assertEqual(result,(False,[])); client.put_object.assert_not_called()
        with self.assertRaisesRegex(RuntimeError,'classified NSE'):
            self.inspect_with(counts,[],True)

    def test_ready_overnight_report_does_not_send_repeated_alerts(self):
        with patch.dict(os.environ,{'READY':'true','MORNING':'false','GITHUB_REPOSITORY':'test/repo','GITHUB_RUN_ID':'1','GITHUB_STEP_SUMMARY':''}),patch.object(report,'urlopen') as send,contextlib.redirect_stdout(io.StringIO()):
            report.main();send.assert_not_called()

    def test_failed_notification_never_exposes_token(self):
        with patch.dict(os.environ,{'READY':'false','TELEGRAM_BOT_TOKEN':'secret-token','TELEGRAM_CHAT_ID':'123','GITHUB_REPOSITORY':'test/repo','GITHUB_RUN_ID':'1','GITHUB_STEP_SUMMARY':''}),patch.object(report,'urlopen',side_effect=OSError('secret-token')),contextlib.redirect_stdout(io.StringIO()):
            with self.assertRaises(RuntimeError) as error:report.main()
            self.assertNotIn('secret-token',str(error.exception))


class CalendarAvailabilityTests(unittest.TestCase):
    def calendar(self, payload=None, error=None, today=DAY, validate_session=True):
        import signal_runtime
        response = Mock()
        response.raise_for_status.side_effect = error
        response.json.return_value = payload if payload is not None else {
            'CM': [{'tradingDate': '26-Jan-2026'}, {'tradingDate': '23-Sep-2026'}]}
        session = MagicMock()
        session.__enter__.return_value = session
        session.get.return_value = response
        with patch('requests.Session', return_value=session):
            result = signal_runtime.load_nse_holidays(today, validate_session=validate_session)
        return result, session, response

    def test_calendar_api_does_not_depend_on_homepage_warmup(self):
        holidays, session, response = self.calendar()
        self.assertEqual(holidays, HOLIDAYS)
        session.get.assert_called_once_with(
            'https://www.nseindia.com/api/holiday-master?type=trading', timeout=10)
        response.raise_for_status.assert_called_once_with()

    def test_calendar_http_failure_still_blocks(self):
        import requests
        for error in (requests.HTTPError('403'), requests.Timeout('timeout')):
            with self.subTest(error=type(error).__name__), self.assertRaises(type(error)):
                self.calendar(error=error)

    def test_invalid_missing_or_wrong_year_calendar_still_blocks(self):
        for payload in ({}, {'CM': []}, {'CM': [{'tradingDate': 'bad-date'}]},
                        {'CM': [{'tradingDate': '26-Jan-2025'}]}):
            with self.subTest(payload=payload), self.assertRaises((KeyError, ValueError)):
                self.calendar(payload=payload)

    def test_calendar_does_not_authorize_holiday_startup(self):
        with self.assertRaisesRegex(ValueError, 'not a regular NSE'):
            self.calendar(today=date(2026, 9, 23))
        holidays, _, _ = self.calendar(today=date(2026, 9, 23), validate_session=False)
        self.assertIn(date(2026, 9, 23), holidays)

    def test_calendar_does_not_authorize_weekend_startup(self):
        with self.assertRaisesRegex(ValueError, 'not a regular NSE'):
            self.calendar(today=date(2026, 9, 26))

    def test_calendar_failure_reports_safe_fail_closed_outputs_even_with_override(self):
        import requests
        for extra in ([], ['--date', str(DAY), '--mark-ready']):
            with self.subTest(extra=extra), \
                    patch('signal_runtime.load_nse_holidays', side_effect=requests.HTTPError('private-signed-url')), \
                    patch.object(readiness, 'inspect') as inspect, \
                    patch.object(readiness, 'output') as output, \
                    patch.object(sys, 'argv', ['pipeline_readiness.py'] + extra):
                with self.assertRaises(RuntimeError) as error:
                    readiness.main()
                values = output.call_args.args[0]
                self.assertEqual(values['ready'], 'false')
                self.assertEqual(values['recover'], 'false')
                self.assertEqual(values['date'], '')
                self.assertEqual(json.loads(values['dates']), [])
                self.assertIn('HTTPError', values['reason'])
                self.assertNotIn('private-signed-url', values['reason'])
                self.assertNotIn('private-signed-url', str(error.exception))
                inspect.assert_not_called()

    def test_uncovered_previous_year_cannot_request_recovery(self):
        with patch.object(readiness, 'datetime') as clock, \
                patch('signal_runtime.load_nse_holidays', return_value=HOLIDAYS), \
                patch.object(readiness, 'inspect') as inspect, \
                patch.object(readiness, 'output') as output, \
                patch.object(sys, 'argv', ['pipeline_readiness.py']):
            clock.now.return_value = datetime(2026, 1, 2, 4, tzinfo=IST)
            with self.assertRaises(RuntimeError):
                readiness.main()
        self.assertEqual(output.call_args.args[0]['recover'], 'false')
        self.assertIn('ValueError', output.call_args.args[0]['reason'])
        inspect.assert_not_called()


class RolloverCalendarTests(unittest.TestCase):
    # Independent fixture of the observed 2027 CM holiday-master response.
    LIVE_2027 = ('26-Jan-2027', '06-Mar-2027', '10-Mar-2027', '22-Mar-2027',
                 '26-Mar-2027', '14-Apr-2027', '15-Apr-2027', '19-Apr-2027',
                 '01-May-2027', '17-May-2027', '16-Jun-2027', '15-Aug-2027',
                 '04-Sep-2027', '02-Oct-2027', '09-Oct-2027', '29-Oct-2027',
                 '30-Oct-2027', '14-Nov-2027', '25-Dec-2027')
    EXPECTED = [date(2026, 12, day) for day in (24, 28, 29, 30, 31)]
    NOW = datetime(2027, 1, 1, 14, 22, tzinfo=IST)

    @staticmethod
    def session(dates):
        session = MagicMock()
        session.__enter__.return_value = session
        session.get.return_value.json.return_value = {
            'CM': [{'tradingDate': day} for day in dates],
        }
        return session

    def calendar(self, dates=None, now=None):
        session = self.session(self.LIVE_2027 if dates is None else dates)
        with patch('requests.Session', return_value=session):
            result = readiness.load_readiness_calendar((now or self.NOW).date())
        session.get.assert_called_once_with(
            'https://www.nseindia.com/api/holiday-master?type=trading', timeout=10)
        session.get.return_value.raise_for_status.assert_called_once_with()
        return result

    def test_rollover_with_observed_current_year_only_and_both_years(self):
        for dates in (self.LIVE_2027, self.LIVE_2027 + ('25-Dec-2026',)):
            with self.subTest(dates=dates):
                calendar = self.calendar(dates)
                for hour in (2, 4, 7, 8, 14):
                    now = self.NOW.replace(hour=hour)
                    self.assertEqual(readiness.completed_session(now, calendar), self.EXPECTED[-1])
                    self.assertEqual(readiness.recent_sessions(self.EXPECTED[-1], calendar), self.EXPECTED)
                self.assertEqual(readiness.completed_session(self.NOW.replace(hour=18), calendar),
                                 date(2027, 1, 1))
                self.assertEqual(readiness.recent_sessions(date(2027, 1, 1), calendar),
                                 self.EXPECTED[1:] + [date(2027, 1, 1)])

    def test_christmas_and_mock_and_sunday_not_regular(self):
        calendar = self.calendar()
        for day in (25, 26, 27):
            self.assertFalse(readiness.regular_session(date(2026, 12, day), calendar))
        self.assertFalse(readiness.regular_session(date(2027, 1, 26), calendar))
        self.assertFalse(readiness.regular_session(date(2027, 1, 2), calendar))

    def test_archive_cannot_stand_in_for_an_entire_year_or_long_lookback(self):
        # Even one live 2026 holiday must not give the entire past year coverage.
        calendar = self.calendar(self.LIVE_2027 + ('25-Dec-2026',))
        for target in (date(2026, 12, 23), date(2026, 1, 27), date(2028, 1, 3)):
            with self.subTest(target=target), self.assertRaises(ValueError):
                readiness.regular_session(target, calendar)
        with self.assertRaises(ValueError):
            readiness.recent_sessions(date(2026, 12, 31), calendar, count=6)

    def test_new_api_holiday_is_honored_without_static_fallback(self):
        calendar = self.calendar(self.LIVE_2027 + ('04-Jan-2027',))
        self.assertFalse(readiness.regular_session(date(2027, 1, 4), calendar))

    def test_current_year_missing_partial_malformed_or_conflicting_blocks(self):
        for dates in ((), ('25-Dec-2026',), ('26-Jan-2027',),
                      self.LIVE_2027[:-1], self.LIVE_2027 + ('bad-date',),
                      self.LIVE_2027 + ('31-Dec-2026',)):
            with self.subTest(dates=dates), self.assertRaises(ValueError):
                self.calendar(dates)

    def test_new_rollover_without_reviewed_historical_archive_blocks(self):
        now = datetime(2028, 1, 3, 4, tzinfo=IST)
        calendar = self.calendar(('26-Jan-2028',), now)
        with self.assertRaises(ValueError):
            readiness.completed_session(now, calendar)

    def test_live_engine_startup_guard_unchanged(self):
        from signal_runtime import load_nse_holidays
        with patch('requests.Session', return_value=self.session(self.LIVE_2027)):
            with self.assertRaisesRegex(ValueError, 'Previous-year NSE calendar required'):
                load_nse_holidays(self.NOW.date())

    def test_cli_check_only_reaches_inspection_with_exact_dated_lookback(self):
        def inspected(target, sessions, mark=False, details=None):
            self.assertEqual(target, self.EXPECTED[-1])
            self.assertEqual(sessions, self.EXPECTED)
            self.assertFalse(mark)
            details['reason'] = 'fixture validated'
            return True, []
        with patch('requests.Session', return_value=self.session(self.LIVE_2027)), \
                patch.object(readiness, 'datetime') as clock, \
                patch.object(readiness, 'inspect', side_effect=inspected) as inspect, \
                patch.object(readiness, 'output') as output, \
                patch.object(sys, 'argv', ['pipeline_readiness.py', '--check-only']):
            clock.now.return_value = self.NOW
            readiness.main()
        inspect.assert_called_once()
        self.assertEqual(output.call_args.args[0]['date'], '2026-12-31')
        self.assertEqual(output.call_args.args[0]['ready'], 'true')
        self.assertEqual(output.call_args.args[0]['recover'], 'false')

    def test_cli_invalid_date_or_incomplete_api_still_refuses_before_inspection(self):
        cases = [(self.LIVE_2027, ['--date', value]) for value in (
            '2026-12-23', '2026-12-24', '2026-12-25', '2026-12-26',
            '2026-12-27', '2027-01-01')]
        cases += [(self.LIVE_2027[:-1], []), (('25-Dec-2026',), []),
                  (self.LIVE_2027 + ('bad-date',), [])]
        for dates, args in cases:
            with self.subTest(args=args, dates=dates), \
                    patch('requests.Session', return_value=self.session(dates)), \
                    patch.object(readiness, 'datetime') as clock, \
                    patch.object(readiness, 'inspect') as inspect, \
                    patch.object(readiness, 'output') as output, \
                    patch.object(sys, 'argv', ['pipeline_readiness.py', '--mark-ready'] + args):
                clock.now.return_value = self.NOW
                with self.assertRaises(RuntimeError):
                    readiness.main()
                inspect.assert_not_called()
                values = output.call_args.args[0]
                self.assertEqual((values['date'], values['ready'], values['recover']),
                                 ('', 'false', 'false'))

    def test_readiness_calendar_does_not_turn_failed_data_check_into_ready_or_recovery(self):
        with patch('requests.Session', return_value=self.session(self.LIVE_2027)), \
                patch.object(readiness, 'datetime') as clock, \
                patch.object(readiness, 'inspect', return_value=(False, [self.EXPECTED[-1]])) as inspect, \
                patch.object(readiness, 'output') as output, \
                patch.object(sys, 'argv', ['pipeline_readiness.py']):
            clock.now.return_value = self.NOW
            with self.assertRaises(RuntimeError):
                readiness.main()
        inspect.assert_called_once()
        values = output.call_args.args[0]
        self.assertEqual((values['date'], values['ready'], values['recover']),
                         ('2026-12-31', 'false', 'false'))

    def test_server_check_only_uses_same_validated_sessions_without_running_producers(self):
        import run_server_pipeline as runner
        with patch('requests.Session', return_value=self.session(self.LIVE_2027)), \
                patch.object(runner, 'datetime') as clock, \
                patch.object(runner, 'prepare') as prepare, \
                patch.dict(os.environ, {}), \
                patch.dict(sys.modules, {'pipeline_heartbeat': SimpleNamespace(ping=Mock()),
                                         'pipeline_readiness_report': SimpleNamespace(main=Mock())}), \
                patch.object(sys, 'argv', ['run_server_pipeline.py', '--check-only']):
            clock.now.return_value = self.NOW
            runner.main()
        prepare.assert_called_once_with(self.EXPECTED[-1], self.EXPECTED, True)


class WorkflowWiringTests(unittest.TestCase):
    def load(self,name):
        return yaml.load((ROOT/'.github/workflows'/name).read_text(encoding='utf-8'),Loader=yaml.BaseLoader)

    def test_only_orchestrator_schedules_pipeline_and_calls_in_order(self):
        main=self.load('overnight_readiness.yml')
        self.assertEqual(len(main['on']['schedule']),5)
        self.assertEqual(main['jobs']['prices']['needs'],'readiness')
        self.assertEqual(main['jobs']['scores']['needs'],['readiness','prices'])
        self.assertEqual(main['jobs']['prices']['strategy']['max-parallel'],'1')
        for name in ('market_data.yml','feature_engineering.yml'):
            workflow=self.load(name)
            self.assertNotIn('schedule',workflow['on'])
            self.assertIn('workflow_call',workflow['on']);self.assertIn('workflow_dispatch',workflow['on'])
            self.assertEqual(workflow['concurrency']['cancel-in-progress'],'false')

    def test_morning_check_is_independent_and_cannot_start_rebuild(self):
        workflow=self.load('overnight_readiness.yml')
        self.assertIn('morning-check',workflow['concurrency']['group'])
        check=next(s for s in workflow['jobs']['readiness']['steps'] if s.get('id')=='check')
        self.assertIn('37 1 * * 1-5',check['env']['CHECK_ONLY'])
        self.assertIn('--check-only',check['run'])
        self.assertEqual(workflow['jobs']['report']['if'],'always()')

    def test_automatic_child_workflows_enforce_cutoff(self):
        for name in ('market_data.yml','feature_engineering.yml'):
            workflow=self.load(name)
            matches=[step for job in workflow['jobs'].values() for step in job.get('steps',[]) if '--check-cutoff' in step.get('run','')]
            self.assertEqual(len(matches),1)
            self.assertEqual(matches[0]['if'],'inputs.automatic')

    def test_feature_workflow_finalizes_only_after_success_then_confirms_manual_run(self):
        steps=self.load('feature_engineering.yml')['jobs']['compute-features']['steps']
        finalize=steps[-2];notify=steps[-1]
        self.assertIn('--date "$TRADE_DATE" --mark-ready --check-only',finalize['run'])
        self.assertNotIn('if',finalize);self.assertNotIn('continue-on-error',finalize)
        for key in ('CC_POSTGRES_URL','AWS_ENDPOINT_URL','AWS_ACCESS_KEY_ID','AWS_SECRET_ACCESS_KEY'):
            self.assertIn('secrets.',finalize['env'][key])
        self.assertIn('workflow_dispatch',notify['if']);self.assertIn('!inputs.automatic',notify['if'])
        self.assertNotIn('always()',notify['if']);self.assertEqual(notify['env']['READY'],'true')
        self.assertEqual(notify['env']['MORNING'],'true')

    def test_overnight_passes_failure_reason_to_report(self):
        jobs=self.load('overnight_readiness.yml')['jobs']
        self.assertEqual(jobs['readiness']['outputs']['reason'],'${{ steps.check.outputs.reason }}')
        step=jobs['report']['steps'][-1]
        self.assertEqual(step['env']['READINESS_REASON'],'${{ needs.readiness.outputs.reason }}')


if __name__=='__main__':unittest.main()
