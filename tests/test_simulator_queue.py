import importlib.util
import sys
import unittest
from pathlib import Path

simulator_path = Path(__file__).parents[1] / "simulador-ami" / "simulador_medidores.py"
spec = importlib.util.spec_from_file_location("simulador_medidores", simulator_path)
assert spec is not None and spec.loader is not None
simulator = importlib.util.module_from_spec(spec)
sys.modules[spec.name] = simulator
spec.loader.exec_module(simulator)
consume_queue_items = simulator.consume_queue_items


class ImmediateQueue:
    def __init__(self, items: list[dict | None]) -> None:
        self.items = items
        self.done = 0

    def get(self):
        async def next_item():
            return self.items.pop(0)

        return next_item()

    def task_done(self) -> None:
        self.done += 1


class ConsumeQueueItemsTests(unittest.TestCase):
    def test_unexpected_error_does_not_leave_queue_unfinished(self) -> None:
        queue = ImmediateQueue([{"id": "fails"}, {"id": "succeeds"}, None])
        processed = []
        errors = []

        async def process_item(item: dict) -> None:
            if item["id"] == "fails":
                raise RuntimeError("simulated sender error")
            processed.append(item["id"])

        worker = consume_queue_items(queue, process_item, errors.append, lambda: None)
        with self.assertRaises(StopIteration):
            worker.send(None)

        self.assertEqual(processed, ["succeeds"])
        self.assertEqual(len(errors), 1)
        self.assertIsInstance(errors[0], RuntimeError)
        self.assertEqual(queue.done, 3)


if __name__ == "__main__":
    unittest.main()
