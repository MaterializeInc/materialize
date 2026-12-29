// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! Splitting a blob into the parts of a multipart upload.

use std::ops::Range;

/// The most parts S3 and GCS each allow in one multipart upload.
///
/// From <https://docs.aws.amazon.com/AmazonS3/latest/userguide/qfacts.html>
pub(crate) const MAX_PARTS: usize = 10_000;

/// Splits `len` bytes into the byte ranges of a multipart upload's parts,
/// numbered from 1.
///
/// Every part but the last is `part_size` bytes, or larger when `len` would
/// otherwise need more than [MAX_PARTS] parts.
pub(crate) fn part_ranges(
    len: usize,
    part_size: usize,
) -> impl Iterator<Item = (u16, Range<usize>)> {
    // `step_by` panics on a zero step, which only an empty blob with a zero
    // `part_size` would reach.
    let part_size = part_size.max(len.div_ceil(MAX_PARTS)).max(1);
    (0..len)
        .step_by(part_size)
        .enumerate()
        .map(move |(i, start)| {
            let part_number = u16::try_from(i + 1).expect("at most MAX_PARTS parts");
            (part_number, start..len.min(start + part_size))
        })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[mz_ore::test]
    fn part_ranges_split() {
        let parts = |len, part_size| part_ranges(len, part_size).collect::<Vec<_>>();

        assert_eq!(parts(0, 0), vec![]);
        assert_eq!(parts(0, 10), vec![]);
        assert_eq!(parts(1, 10), vec![(1, 0..1)]);
        assert_eq!(parts(9, 10), vec![(1, 0..9)]);
        assert_eq!(parts(10, 10), vec![(1, 0..10)]);
        assert_eq!(parts(11, 10), vec![(1, 0..10), (2, 10..11)]);
        assert_eq!(parts(19, 10), vec![(1, 0..10), (2, 10..19)]);
        assert_eq!(parts(20, 10), vec![(1, 0..10), (2, 10..20)]);
        assert_eq!(parts(21, 10), vec![(1, 0..10), (2, 10..20), (3, 20..21)]);

        // Past `MAX_PARTS` full parts, parts grow to stay within the limit.
        let part_size = 8 * 1024 * 1024;
        let len = MAX_PARTS * part_size + 1;
        let ranges = parts(len, part_size);
        assert_eq!(ranges.len(), MAX_PARTS);
        assert_eq!(ranges.last().map(|(_, r)| r.end), Some(len));
    }
}
