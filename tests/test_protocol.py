import json
import struct
import unittest

from protocol.framing import (
    MAX_MESSAGE_BYTES, FrameDecoder, ProtocolError, encode_frame,
)
from protocol.validation import ValidationError, parse_request


def body(**overrides) -> bytes:
    obj = {"type": "sort", "array": [3, 1, 2], "workers": 2}
    obj.update(overrides)
    return json.dumps(obj).encode("utf-8")


class TestFraming(unittest.TestCase):
    def test_roundtrip(self):
        obj = {"a": 1}
        msgs = FrameDecoder().feed(encode_frame(obj))
        self.assertEqual(len(msgs), 1)
        self.assertEqual(json.loads(msgs[0]), obj)

    def test_byte_by_byte(self):
        frame = encode_frame({"a": 1})
        dec = FrameDecoder()
        for b in frame[:-1]:
            self.assertEqual(dec.feed(bytes([b])), [])
        msgs = dec.feed(frame[-1:])
        self.assertEqual(len(msgs), 1)
        self.assertEqual(json.loads(msgs[0]), {"a": 1})

    def test_two_frames_in_one_chunk(self):
        data = encode_frame({"n": 1}) + encode_frame({"n": 2})
        msgs = FrameDecoder().feed(data)
        self.assertEqual([json.loads(m) for m in msgs], [{"n": 1}, {"n": 2}])

    def test_frame_plus_partial_next(self):
        f1, f2 = encode_frame({"n": 1}), encode_frame({"n": 2})
        dec = FrameDecoder()
        msgs = dec.feed(f1 + f2[:3])
        self.assertEqual(len(msgs), 1)
        msgs = dec.feed(f2[3:])
        self.assertEqual(json.loads(msgs[0]), {"n": 2})

    def test_returns_bytes(self):
        msgs = FrameDecoder().feed(encode_frame({"a": 1}))
        self.assertIsInstance(msgs[0], bytes)

    def test_too_big_length(self):
        header = struct.pack("!I", MAX_MESSAGE_BYTES + 1)
        with self.assertRaises(ProtocolError):
            FrameDecoder().feed(header)  

    def test_encode_rejects_nan(self):
        with self.assertRaises(ValueError):
            encode_frame({"x": float("nan")})


class TestValidation(unittest.TestCase):
    def test_valid(self):
        req = parse_request(body())
        self.assertEqual(req.array, [3, 1, 2])
        self.assertEqual(req.workers, 2)

    def test_valid_floats_and_negatives(self):
        req = parse_request(body(array=[-1, 2.5, 0]))
        self.assertEqual(req.array, [-1, 2.5, 0])

    def test_broken_json(self):
        with self.assertRaises(ValidationError):
            parse_request(b'{"type": "sort", ')

    def test_not_utf8(self):
        with self.assertRaises(ValidationError):
            parse_request(b"\xff\xfe\x00")

    def test_root_not_object(self):
        with self.assertRaises(ValidationError):
            parse_request(b"[1, 2, 3]")

    def test_unknown_type(self):
        with self.assertRaises(ValidationError):
            parse_request(body(type="hack"))

    def test_bool_in_array(self):
        with self.assertRaises(ValidationError):
            parse_request(body(array=[1, True, 3]))

    def test_string_in_array(self):
        with self.assertRaises(ValidationError):
            parse_request(body(array=[1, "2", 3]))

    def test_array_not_list(self):
        with self.assertRaises(ValidationError):
            parse_request(body(array="123"))

    def test_nan(self):
        raw = b'{"type": "sort", "array": [NaN], "workers": 2}'
        with self.assertRaises(ValidationError):
            parse_request(raw)

    def test_infinity(self):
        raw = b'{"type": "sort", "array": [Infinity], "workers": 2}'
        with self.assertRaises(ValidationError):
            parse_request(raw)

    def test_1e999(self):
        raw = b'{"type": "sort", "array": [1e999], "workers": 2}'
        with self.assertRaises(ValidationError):
            parse_request(raw)

    def test_empty_array(self):
        with self.assertRaises(ValidationError):
            parse_request(body(array=[]))

    def test_workers_zero(self):
        with self.assertRaises(ValidationError):
            parse_request(body(workers=0))

    def test_workers_too_many(self):
        with self.assertRaises(ValidationError):
            parse_request(body(workers=33))

    def test_workers_bool(self):
        with self.assertRaises(ValidationError):
            parse_request(body(workers=True))

    def test_workers_float(self):
        with self.assertRaises(ValidationError):
            parse_request(body(workers=2.0))

    def test_extra_field(self):
        with self.assertRaises(ValidationError):
            parse_request(body(evil="x"))

    def test_missing_field(self):
        raw = b'{"type": "sort", "array": [1]}'
        with self.assertRaises(ValidationError):
            parse_request(raw)

    def test_deep_nesting(self):
        raw = b"[" * 100_000 + b"]" * 100_000
        with self.assertRaises(ValidationError):
            parse_request(raw)


if __name__ == "__main__":
    unittest.main()