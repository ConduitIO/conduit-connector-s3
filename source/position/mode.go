// Copyright © 2026 Meroxa, Inc.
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

package position

import (
	"errors"
	"fmt"
)

// ErrModeSwitchMidSnapshot is the stable error code of a pipeline switched
// to notification mode while its listing snapshot is unfinished: the keys
// after the snapshot's last key are not delivered, so no watermark is safe.
var ErrModeSwitchMidSnapshot = errors.New("s3.notification.mode_switch_mid_snapshot")

// ErrModeSwitchUnsupported is the stable error code of a saved position the
// configured mode cannot continue from: a notification position in listing
// mode, or a v0.9.x change capture position in notification mode.
var ErrModeSwitchUnsupported = errors.New("s3.source.mode_switch_unsupported")

// ErrModeSwitchRequiresReset is the stable error code of a listing change
// capture position opened in notification mode. Listing mode can miss an
// object that became visible more than lookbackPeriod after its
// LastModified; notification mode starting at the listing watermark would
// never deliver it, so the switch is refused and the pipeline must start
// from a new snapshot (DeVaris, 2026-12-15).
var ErrModeSwitchRequiresReset = errors.New("s3.source.mode_switch_requires_reset")

// StartNotifications decides how notification mode continues from p, the
// object position (the cursor's object position when p was inside an
// object). It returns the state to start from; a state in the snapshot phase
// with a zero cut means a new snapshot.
//
//   - no position, or a v0.9.x snapshot position: a new snapshot (a v0.9.x
//     snapshot holds no cut, so it starts over, as in listing mode);
//   - a v4 position, in either phase: continued as is;
//   - a listing change capture position (v2, or v0.9.x): refused
//     (ErrModeSwitchRequiresReset);
//   - a v2 snapshot position: refused (ErrModeSwitchMidSnapshot).
func StartNotifications(p Parsed) (NotificationV4, error) {
	if p.Notification != nil {
		return *p.Notification, nil
	}
	// Invariant 3: a listing watermark is not a safe starting point for
	// notification mode. Listing can miss an object that became visible
	// later than lookbackPeriod, and reconciliation from that watermark
	// would never list it, so the switch fails closed and the user resets
	// to a new snapshot.
	// guard: mode-switch-requires-reset tests=TestStartNotifications
	if (p.V2 != nil && p.V2.CDC != nil) || (p.V1 != nil && p.V1.Type == TypeCDC) {
		return NotificationV4{}, fmt.Errorf("%w: the saved position belongs to a listing pipeline in change capture; listing mode can miss objects that became visible later than lookbackPeriod, and notification mode would never deliver them; reset the pipeline's position to start notification mode from a new snapshot (objects already delivered are delivered again)",
			ErrModeSwitchRequiresReset)
	}
	if p.V2 != nil && p.V2.Snapshot != nil {
		return NotificationV4{}, fmt.Errorf("%w: the saved position is inside a listing snapshot; reset the pipeline's position to start notification mode from a new snapshot (objects already delivered are delivered again)",
			ErrModeSwitchMidSnapshot)
	}
	return NotificationV4{Snapshot: &SnapshotV2{}}, nil
}
