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
	"time"
)

// ErrModeSwitchMidSnapshot is the stable error code of a pipeline switched
// to notification mode while its listing snapshot is unfinished: the keys
// after the snapshot's last key are not delivered, so no watermark is safe.
var ErrModeSwitchMidSnapshot = errors.New("s3.notification.mode_switch_mid_snapshot")

// ErrModeSwitchUnsupported is the stable error code of a saved position the
// configured mode cannot continue from: a notification position in listing
// mode, or a v0.9.x change capture position in notification mode.
var ErrModeSwitchUnsupported = errors.New("s3.source.mode_switch_unsupported")

// StartNotifications decides how notification mode continues from p, the
// object position (the cursor's object position when p was inside an
// object). It returns the state to start from; a state in the snapshot phase
// with a zero cut means a new snapshot.
//
//   - no position, or a v0.9.x snapshot position: a new snapshot (a v0.9.x
//     snapshot holds no cut, so it starts over, as in listing mode);
//   - a v4 position, in either phase: continued as is;
//   - a v2 change capture position (S, E, R): watching with W = S.Time,
//     lowered to the initiation time of every upload tracked in R. Every
//     version with LastModified before S.Time has been delivered, except the
//     completed objects of uploads in R, whose LastModified is their
//     initiation time. The versions in E are above S and are delivered again
//     (duplicates, never a skip);
//   - a v2 snapshot position: refused (ErrModeSwitchMidSnapshot); the keys
//     after its last key are not delivered;
//   - a v0.9.x change capture position: refused (ErrModeSwitchUnsupported);
//     it holds no tracked uploads, so an upload in progress below it would be
//     missed. Running listing mode once upgrades it to v2.
func StartNotifications(p Parsed) (NotificationV4, error) {
	switch {
	case p.Notification != nil:
		return *p.Notification, nil
	case p.V2 != nil && p.V2.CDC != nil:
		c := p.V2.CDC
		w := c.S.Time
		for _, u := range c.Tracked {
			// Invariant 2: W never passes an object that was not delivered;
			// the completed object of a tracked upload is stamped with its
			// initiation time.
			// guard: mode-switch-holds-tracked-uploads tests=TestStartNotifications
			if u.Initiated.Before(w) {
				w = u.Initiated
			}
		}
		return NotificationV4{W: w.UTC().Truncate(time.Millisecond)}, nil
	case p.V2 != nil && p.V2.Snapshot != nil:
		return NotificationV4{}, fmt.Errorf("%w: the saved position is inside a listing snapshot; finish the snapshot in listing mode, or reset the pipeline's position (objects are delivered again)",
			ErrModeSwitchMidSnapshot)
	case p.V1 != nil && p.V1.Type == TypeCDC:
		return NotificationV4{}, fmt.Errorf("%w: the saved position was written by v0.9.x and holds no tracked multipart uploads; run the pipeline once in listing mode (which upgrades the position), then switch",
			ErrModeSwitchUnsupported)
	default:
		return NotificationV4{Snapshot: &SnapshotV2{}}, nil
	}
}
