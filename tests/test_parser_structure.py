"""Regression coverage for the RaceControl card nesting change.

The confirmed 2026-12-02 markup wraps h4/race-header/marquee-content in
div.race-info inside div.scheduled-card. The parser must accept it without
weakening the independent completeness anchor that rejects partial schedules.
"""

import unittest
from datetime import datetime, timezone

import bot


class ParserStructureRegressionTests(unittest.TestCase):
    NOW = datetime(2026, 12, 2, 8, 45, tzinfo=timezone.utc)

    @staticmethod
    def modern_card(title, badges, *, css_class="scheduled-race-card position-relative"):
        """Current RaceControl structure: nested race-info / marquee wrappers."""
        items = "".join(f'<span class="badge">{b}</span>' for b in badges)
        return (
            f'<div class="{css_class}">'
            '<div class="align-items-center scheduled-card">'
            '<span class="badge tier-badge">Beginner</span>'
            f'<img alt="{title}">'
            '<div class="race-info">'
            f'<h4 class="text-white fs-xl mb-2">{title}</h4>'
            '<div class="race-header"><span>Duration</span><span>30 minutes</span></div>'
            '<div class="race-header"><span>Track</span><span>Spa</span></div>'
            '<div class="mt-2 me-n3"><div class="marquee">'
            f'<div class="marquee-content scroll flex-nowrap">{items}</div>'
            '</div></div></div></div></div>'
        )

    @staticmethod
    def legacy_card(title, badges, *, css_class="scheduled-race-card"):
        """Previously supported flat structure: direct children of the card."""
        items = "".join(f'<span class="badge">{b}</span>' for b in badges)
        return (
            f'<div class="{css_class}">'
            '<span class="badge tier-badge">Beginner</span>'
            f'<h4>{title}</h4>'
            '<div class="race-header"><span>Track</span><span>Spa</span></div>'
            '<div class="race-header"><span>Duration</span><span>30 minutes</span></div>'
            f'<div class="marquee-content">{items}</div>'
            '</div>'
        )

    def partial_diagnostics(self, html):
        """Read diagnostics of a rejected parse without changing bot.py."""
        try:
            bot.parse_rc_html(html, now=self.NOW)
        except bot.ScheduleParseError as exc:
            self.assertIn("race card missing from selector", str(exc))
            traceback = exc.__traceback__
        else:
            self.fail("expected ScheduleParseError")
        while traceback.tb_next is not None:
            traceback = traceback.tb_next
        return traceback.tb_frame.f_locals["diagnostics"]

    def test_current_nested_structure_is_parsed(self):
        html = (
            self.modern_card("LMGT3 Fixed", ("2 Dec at 9:30am", "2 Dec at 10:15am"))
            + self.modern_card("LMP3 Fixed", ("2 Dec at 11:00am",))
        )
        parsed = bot.parse_rc_html(html, now=self.NOW)
        self.assertEqual(len(parsed.events), 3)
        self.assertEqual(parsed.diagnostics["cards_found"], 2)
        self.assertEqual(parsed.diagnostics["cards_processed"], 2)
        self.assertEqual(parsed.diagnostics["structure_mismatch"], 0)
        self.assertEqual(parsed.diagnostics["badges_seen"], 3)
        self.assertEqual(parsed.diagnostics["badges_parsed"], 3)

    def test_previous_flat_structure_still_parsed(self):
        html = (
            self.legacy_card("Series A", ("2 Dec at 9:30am",))
            + self.legacy_card("Series B", ("2 Dec at 10:15am",))
        )
        parsed = bot.parse_rc_html(html, now=self.NOW)
        self.assertEqual(len(parsed.events), 2)
        self.assertEqual(parsed.diagnostics["cards_found"], 2)
        self.assertEqual(parsed.diagnostics["structure_mismatch"], 0)

    def test_one_card_without_selector_class_is_rejected(self):
        html = (
            self.modern_card("Series A", ("2 Dec at 9:30am",))
            + self.modern_card("Series B", ("2 Dec at 10:15am",),
                               css_class="position-relative")
        )
        diagnostics = self.partial_diagnostics(html)
        self.assertEqual(diagnostics["cards_found"], 1)
        self.assertEqual(diagnostics["structure_mismatch"], 1)

    def test_two_cards_without_selector_class_are_both_counted(self):
        # Without multiplicity tracking both orphan blocks would collapse to
        # a single id(None) and the mismatch count would be wrong.
        html = (
            self.modern_card("Series A", ("2 Dec at 9:30am",),
                             css_class="position-relative")
            + self.modern_card("Series B", ("2 Dec at 10:15am",),
                               css_class="position-relative")
            + self.modern_card("Series C", ("2 Dec at 11:00am",))
        )
        diagnostics = self.partial_diagnostics(html)
        self.assertEqual(diagnostics["cards_found"], 1)
        self.assertEqual(diagnostics["structure_mismatch"], 2)

    def test_two_independent_blocks_under_one_card_are_not_collapsed(self):
        extra_block = (
            '<div class="race-info"><h4>Extra Race</h4>'
            '<div class="race-header"><span>Track</span><span>Spa</span></div>'
            '<div class="race-header"><span>Duration</span><span>30 minutes</span></div>'
            '<div class="mt-2 me-n3"><div class="marquee">'
            '<div class="marquee-content">'
            '<span class="badge">2 Dec at 11:00am</span>'
            '</div></div></div></div>'
        )
        card = self.modern_card("Series A", ("2 Dec at 9:30am",))
        html = card.replace("</div></div></div>", extra_block + "</div></div></div>", 1)
        self.assertNotEqual(html, card)
        diagnostics = self.partial_diagnostics(html)
        self.assertEqual(diagnostics["cards_found"], 1)
        self.assertEqual(diagnostics["structure_mismatch"], 1)

    def test_incomplete_badges_still_rejected(self):
        html = self.modern_card("Series A", ("2 Dec at 9:30am", "not a badge"))
        with self.assertRaisesRegex(bot.ScheduleParseError, "partial badge parsing"):
            bot.parse_rc_html(html, now=self.NOW)


if __name__ == "__main__":
    unittest.main()
