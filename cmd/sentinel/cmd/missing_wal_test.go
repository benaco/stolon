// Copyright 2026 Sorint.lab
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

package cmd

import (
	"testing"
	"time"

	"github.com/sorintlab/stolon/internal/cluster"
	"github.com/sorintlab/stolon/internal/common"
)

// missingWalClusterData returns a cluster with master db1 on keeper1 and
// standby db2 on keeper2, where db2 needs a wal segment (3) older than the
// oldest one the master still has (5).
func missingWalClusterData(maxStandbysPerSender uint16) *cluster.ClusterData {
	keeper := func(uid string) *cluster.Keeper {
		return &cluster.Keeper{
			UID:    uid,
			Spec:   &cluster.KeeperSpec{},
			Status: cluster.KeeperStatus{Healthy: true, LastHealthyTime: now},
		}
	}
	return &cluster.ClusterData{
		Cluster: &cluster.Cluster{
			UID:        "cluster1",
			Generation: 1,
			Spec: &cluster.ClusterSpec{
				ConvergenceTimeout:   &cluster.Duration{Duration: cluster.DefaultConvergenceTimeout},
				InitTimeout:          &cluster.Duration{Duration: cluster.DefaultInitTimeout},
				SyncTimeout:          &cluster.Duration{Duration: cluster.DefaultSyncTimeout},
				MaxStandbysPerSender: cluster.Uint16P(maxStandbysPerSender),
				UsePgrewind:          cluster.BoolP(true),
			},
			Status: cluster.ClusterStatus{
				CurrentGeneration: 1,
				Phase:             cluster.ClusterPhaseNormal,
				Master:            "db1",
			},
		},
		Keepers: cluster.Keepers{
			"keeper1": keeper("keeper1"),
			"keeper2": keeper("keeper2"),
		},
		DBs: cluster.DBs{
			"db1": &cluster.DB{
				UID:        "db1",
				Generation: 1,
				ChangeTime: time.Time{},
				Spec: &cluster.DBSpec{
					KeeperUID: "keeper1",
					InitMode:  cluster.DBInitModeNone,
					Role:      common.RoleMaster,
					Followers: []string{"db2"},
				},
				Status: cluster.DBStatus{
					Healthy:           true,
					CurrentGeneration: 1,
					XLogPos:           9 * 16 * 1024 * 1024,
					OlderWalFile:      "000000010000000000000005",
				},
			},
			"db2": &cluster.DB{
				UID:        "db2",
				Generation: 2,
				ChangeTime: time.Time{},
				Spec: &cluster.DBSpec{
					KeeperUID: "keeper2",
					InitMode:  cluster.DBInitModeNone,
					Role:      common.RoleStandby,
					Followers: []string{},
					FollowConfig: &cluster.FollowConfig{
						Type:  cluster.FollowTypeInternal,
						DBUID: "db1",
					},
				},
				Status: cluster.DBStatus{
					Healthy:           true,
					CurrentGeneration: 2,
					XLogPos:           3 * 16 * 1024 * 1024,
				},
			},
		},
		Proxy: &cluster.Proxy{
			Generation: 1,
			Spec: cluster.ProxySpec{
				MasterDBUID:    "db1",
				EnabledProxies: []string{},
			},
		},
	}
}

func missingWalSentinel(cd *cluster.ClusterData) *Sentinel {
	s := &Sentinel{
		uid:                    "sentinel01",
		UIDFn:                  testUIDFn,
		RandFn:                 testRandFn,
		dbConvergenceInfos:     make(map[string]*DBConvergenceInfo),
		dbNotIncreasingXLogPos: map[string]int64{"db2": cluster.DefaultDBNotIncreasingXLogPosTimes + 1},
	}
	for _, db := range cd.DBs {
		s.dbConvergenceInfos[db.UID] = &DBConvergenceInfo{Generation: 0, Timer: int64(-1000 * time.Hour)}
	}
	curUID = 2
	return s
}

// A db removed because the master lacks its wals is replaced by one that
// must not try pg_rewind, see DBSpec.ForceFullResync.
func TestUpdateClusterMissingWalsForcesFullResync(t *testing.T) {
	cd := missingWalClusterData(1)
	outcd, err := missingWalSentinel(cd).updateCluster(cd, cluster.ProxiesInfo{})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if _, ok := outcd.DBs["db2"]; ok {
		t.Fatalf("db2 should have been removed")
	}
	db3, ok := outcd.DBs["db3"]
	if !ok {
		t.Fatalf("expected new db db3, got dbs %v", outcd.DBs)
	}
	if db3.Spec.KeeperUID != "keeper2" || db3.Spec.InitMode != cluster.DBInitModeResync {
		t.Fatalf("expected db3 on keeper2 with InitMode resync, got keeper %q, InitMode %q", db3.Spec.KeeperUID, db3.Spec.InitMode)
	}
	if !db3.Spec.ForceFullResync {
		t.Errorf("expected db3 to have ForceFullResync")
	}
	if outcd.Keepers["keeper2"].Status.NeedsFullResync {
		t.Errorf("expected keeper2 NeedsFullResync to be cleared once db3 was created")
	}
}

// If no db replaces the removed one in the same pass, the keeper keeps
// NeedsFullResync for a later one.
func TestUpdateClusterMissingWalsKeepsNeedsFullResync(t *testing.T) {
	cd := missingWalClusterData(0)
	outcd, err := missingWalSentinel(cd).updateCluster(cd, cluster.ProxiesInfo{})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	for uid, db := range outcd.DBs {
		if db.Spec.KeeperUID == "keeper2" {
			t.Fatalf("expected no db on keeper2, got %q", uid)
		}
	}
	if !outcd.Keepers["keeper2"].Status.NeedsFullResync {
		t.Errorf("expected keeper2 NeedsFullResync to stay set")
	}
}
