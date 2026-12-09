// Copyright 2026 The Drasi Authors.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package com.github.nexmark.flink.utils;

/**
 * Stand-in for upstream's NexmarkUtils, which depends on Flink and Jackson.
 * Only what the generator uses: the two enums, and RateShape.stepLengthSec
 * computed as upstream does (2 steps for SQUARE, 10 for SINE).
 */
public class NexmarkUtils {
	public enum RateUnit { PER_SECOND, PER_MINUTE }

	public enum RateShape {
		SQUARE,
		SINE;

		public int stepLengthSec(int ratePeriodSec) {
			int n = this == SQUARE ? 2 : 10;
			return (ratePeriodSec + n - 1) / n;
		}
	}
}
