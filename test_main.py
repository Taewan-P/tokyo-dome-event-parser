import unittest
from datetime import datetime, timezone
from unittest.mock import patch

from main import get_events, parse_events


DECEMBER = """
<ul class="m-link-event">
  <li class="m-link-event__item">
    <div class="m-link-event__wrap">
      <div class="m-link-event__date">
        <span class="m-link-event__dateText">12月9日（水）</span>
      </div>
      <div class="m-link-event__content">
        <div class="m-link-event__contentItem">
          <div class="m-link-event__head">
            <a class="m-link-event__title">
              <span class="m-link-event__titleText">Number_i LIVE TOUR No.III</span>
            </a>
            <span class="m-link-event__time">Doors open 16:30/Start 18:30</span>
          </div>
          <div class="m-link-event__foot"><a>Ticket agency</a></div>
        </div>
        <div class="m-link-event__contentItem">
          <div class="m-link-event__head">
            <span class="m-link-event__titleText">Second show</span>
          </div>
        </div>
      </div>
    </div>
  </li>
  <li class="m-link-event__item">
    <span class="m-link-event__dateText">12月10日（木）</span>
  </li>
</ul>
"""

JANUARY = """
<ul class="m-link-event">
  <li class="m-link-event__item">
    <span class="m-link-event__dateText">1月1日（金）</span>
    <div class="m-link-event__content">
      <div class="m-link-event__contentItem">
        <div class="m-link-event__head">
          <span class="m-link-event__titleText">New Year show</span>
          <span class="m-link-event__time">Show starts at 17:00</span>
        </div>
      </div>
    </div>
  </li>
</ul>
"""


class ScheduleTests(unittest.TestCase):
    def test_parses_all_events_on_a_date_and_skips_empty_days(self):
        self.assertEqual(
            parse_events(DECEMBER, 2026, 12),
            [
                {"date": "2026-12-09", "name": "Number_i LIVE TOUR No.III", "start_time": "18:30"},
                {"date": "2026-12-09", "name": "Second show", "start_time": "00:00"},
            ],
        )

    def test_fetches_current_and_next_month_in_tokyo_time(self):
        instant = datetime(2026, 11, 30, 15, 30, tzinfo=timezone.utc)
        with patch("main.datetime") as clock, patch(
            "main.fetch_schedule_html", side_effect=[DECEMBER, JANUARY]
        ) as fetch:
            clock.now.side_effect = lambda tz=None: instant.astimezone(tz)
            events = get_events()

        self.assertEqual([call.args for call in fetch.call_args_list], [(2026, 12), (2027, 1)])
        self.assertIn({"date": "2027-01-01", "name": "New Year show", "start_time": "17:00"}, events)

    def test_rejects_a_page_without_calendar_rows(self):
        with self.assertRaises(ValueError):
            parse_events("<h1>Under maintenance</h1>", 2026, 12)

    def test_rejects_the_wrong_month(self):
        with self.assertRaises(ValueError):
            parse_events(DECEMBER, 2027, 1)

    def test_a_calendar_with_no_events_is_valid(self):
        html = """
        <ul class="m-link-event">
          <li class="m-link-event__item"><span class="m-link-event__dateText">1月1日（金）</span></li>
        </ul>
        """
        self.assertEqual(parse_events(html, 2027, 1), [])
