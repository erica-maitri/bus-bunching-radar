"""Unit tests for the 3-stage Bus Bunching Radar pipeline and control math."""

import sys
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from src.pipeline.processor import BusBunchingPipeline, solve_optimal_hold


class TestBusBunchingPipeline(unittest.TestCase):
    def test_clean_drops_bad_gps_and_duplicates(self):
        pipe = BusBunchingPipeline()
        bad_lat = {
            "bus_id": "B13", "route_id": "R1", "ts": "2026-11-28T10:00:00Z",
            "lat": 999.0, "lon": 77.6024, "speed_kmh": 20.0, "seq": 1,
        }
        self.assertIsNone(pipe.clean_and_map(bad_lat))

        good = {
            "bus_id": "B13", "route_id": "R1", "ts": "2026-11-28T10:00:05Z",
            "lat": 12.9808, "lon": 77.6024, "speed_kmh": 22.0, "seq": 2,
        }
        cleaned = pipe.clean_and_map(good)
        self.assertIsNotNone(cleaned)
        self.assertEqual(cleaned["current_stop_id"], "R1-S3")
        self.assertTrue(cleaned["at_stop"])
        self.assertIsNone(pipe.clean_and_map(good))

    def test_optimal_hold_shrinks_with_onboard_load(self):
        light_bus = solve_optimal_hold(actual_hw_sec=95, behind_hw_sec=505, onboard_pax=12)
        heavy_bus = solve_optimal_hold(actual_hw_sec=95, behind_hw_sec=505, onboard_pax=52)
        self.assertGreater(light_bus["hold_sec"], heavy_bus["hold_sec"])
        self.assertLess(light_bus["wait_after_sec"], light_bus["wait_before_sec"])
        self.assertGreater(light_bus["net_pax_min_saved"], 0.0)

    def test_stateful_headway_and_packed_bus_skips_hold(self):
        pipe = BusBunchingPipeline()
        pipe.update_load({"bus_id": "B13", "route_id": "R1", "passengers": 54, "capacity": 60})
        pipe.update_load({"bus_id": "B14", "route_id": "R1", "passengers": 18, "capacity": 60})
        pipe.update_traffic({
            "event_id": "TE-JAM-R1S3", "route_id": "R1", "stop_id": "R1-S3",
            "delay_sec": 180, "severity": "HIGH", "active": True,
        })

        p13 = pipe.clean_and_map({
            "bus_id": "B13", "route_id": "R1", "ts": "2026-11-28T10:00:00Z",
            "lat": 12.9808, "lon": 77.6024, "speed_kmh": 3.0, "seq": 10,
        })
        self.assertIsNone(pipe.compute_headway(p13))

        p14 = pipe.clean_and_map({
            "bus_id": "B14", "route_id": "R1", "ts": "2026-11-28T10:01:35Z",
            "lat": 12.9808, "lon": 77.6024, "speed_kmh": 38.0, "seq": 10,
        })
        hw = pipe.compute_headway(p14)
        self.assertIsNotNone(hw)
        self.assertEqual(hw["actual_hw_sec"], 95)
        self.assertTrue(hw["bunched"])

        routed = pipe.enrich_and_route(hw)
        alert = routed["alert"]
        self.assertIsNotNone(alert)
        self.assertEqual(alert["action_type"], "OPTIMAL_HOLD")
        self.assertEqual(alert["severity"], "CRITICAL")
        self.assertLess(alert["wait_after_sec"], alert["wait_before_sec"])
        self.assertGreater(alert["net_pax_min_saved"], 0.0)
        self.assertIn("R1-S4 (Tech Park)", alert["recommended_action"])

        # Now pack B14 to 85% load -> optimizer switches to EXPRESS_SKIP_STOP
        pipe.update_load({"bus_id": "B14", "route_id": "R1", "passengers": 51, "capacity": 60})
        p13_s5 = pipe.clean_and_map({
            "bus_id": "B13", "route_id": "R1", "ts": "2026-11-28T10:05:00Z",
            "lat": 12.9810, "lon": 77.6140, "speed_kmh": 15.0, "seq": 11,
        })
        pipe.compute_headway(p13_s5)
        p14_s5 = pipe.clean_and_map({
            "bus_id": "B14", "route_id": "R1", "ts": "2026-11-28T10:06:20Z",
            "lat": 12.9810, "lon": 77.6140, "speed_kmh": 35.0, "seq": 11,
        })
        hw2 = pipe.compute_headway(p14_s5)
        routed2 = pipe.enrich_and_route(hw2)
        self.assertEqual(routed2["alert"]["action_type"], "EXPRESS_SKIP_STOP")


if __name__ == "__main__":
    unittest.main()
