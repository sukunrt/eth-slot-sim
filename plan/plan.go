// Package plan turns a config into the run's plan: the schedule draw, the topology and the
// peer graph, all drawn once. The run dir carries them as schedule.json (with the resolved
// config as its run section) and topology.json, the only inputs either backend reads.
package plan

import (
	"encoding/json"
	"os"
	"path/filepath"

	"github.com/ethp2p/slot-sim/config"
	"github.com/ethp2p/slot-sim/schedule"
	"github.com/ethp2p/slot-sim/topology"
)

type Plan struct {
	Config *config.Config
	// Nil without an attestation block (block-only). Its presence, not attestation.enabled,
	// is the gate: the column, sync and decoupled phases keep the block for V and the
	// deadlines.
	Assignment *schedule.Assignment
	Topology   *topology.Topology
}

func Build(c *config.Config) (*Plan, error) {
	a, err := draw(c)
	if err != nil {
		return nil, err
	}
	tc := c.Topology
	tp := topology.Params{
		NumNodes:          tc.NumNodes,
		Degree:            tc.Degree,
		Seed:              tc.Seed,
		SuperNodeFraction: tc.SuperNodeFraction,
		MinLatencyMs:      tc.MinLatencyMs,
		LatencyMultiple:   tc.LatencyMultiple,
		Bandwidth: topology.Bandwidth{HomeUp: tc.HomeUploadMbps, HomeDown: tc.HomeDownloadMbps,
			SuperUp: tc.SuperUploadMbps, SuperDown: tc.SuperDownloadMbps},
	}
	var topo *topology.Topology
	if a != nil {
		topo = topology.Subnet(tp, a)
	} else {
		topo = topology.Random(tp)
	}
	if tc.Placement != nil {
		placement := make([]topology.Placement, len(tc.Placement))
		for i, p := range tc.Placement {
			placement[i] = topology.Placement{Country: p.Country, Supernode: p.Supernode}
		}
		topo = topo.Place(tp, placement)
	}
	return &Plan{Config: c, Assignment: a, Topology: topo}, nil
}

// draw maps the config onto the draw. Proposers come from the topology's supernode set, the
// same set that gets supernode bandwidth.
func draw(c *config.Config) (*schedule.Assignment, error) {
	a := c.Attestation
	if a == nil {
		return nil, nil
	}
	targetAggregators := func(t int) int {
		if a.AggregateDueMs > 0 {
			return t
		}
		return 0
	}
	p := schedule.DrawParams{
		N:                            c.Topology.NumNodes,
		V:                            a.Validators,
		C:                            a.Committees,
		Sc:                           a.CommitteeSize,
		SubnetCount:                  a.SubnetCount,
		SubnetsPerNode:               a.SubnetsPerNode,
		SubscribeFloor:               a.SubscribeFloor,
		TargetAggregators:            targetAggregators(a.TargetAggregators),
		Seed:                         c.Seed,
		NumSlots:                     c.NumSlots,
		FCCommitteesPerSubnetPerSlot: 1,
		Dist:                         "uniform",
	}
	if c.DataColumnsOn() {
		dc := c.DataColumns
		p.NumColumns = dc.NumColumns
		p.CustodyFloor = dc.CustodyFloor
		p.FullCustodyFraction = dc.FullCustodyFraction
		p.ColumnBackboneFloor = dc.ColumnBackboneFloor
		p.PerSubnetFloor = dc.PerSubnetFloor
	}
	if c.SyncOn() {
		p.SyncSize = c.Sync.Size
		p.SyncSubnets = c.Sync.Subnets
		p.SyncTargetAggregators = targetAggregators(c.Sync.TargetAggregators)
	}
	if vd := c.ValidatorDistribution; vd != nil && vd.Type != "uniform" {
		p.Dist = vd.Type
		p.RegularWeights = vd.Regular.Weights
		p.SuperMin = vd.Super.Min
		p.SuperMax = vd.Super.Max
		p.SuperMean = vd.Super.Mean
		p.DistSeed = vd.Seed
		p.ExplicitCounts = vd.Counts
	}
	if c.EPBS.Enabled {
		p.PTCSize = c.EPBS.PTCSize
	}
	if c.DecoupledOn() {
		dc := c.DecoupledConsensus
		p.Decoupled = true
		p.AcVoteSize = dc.AcVoteSize
		p.AcSlotsPerFinalitySlot = dc.AcSlotsPerFinalitySlot
		p.FsSubnets = dc.FsSubnets
		p.FinalityAttestationAggregators = dc.FinalityAttestationAggregators
		if c.PQOn() && c.PQ.MergeMode == config.PQMergeProofAggregators {
			p.ProofAggregators = c.PQ.ProofAggregators
		}
		p.ValidatorSegregation = dc.ValidatorSegregation
		p.FCAttestationStaggerBuckets = c.FCAttestationStaggerBuckets()
		p.FCCommitteesPerSubnetPerSlot = dc.FCCommitteesPerSubnetPerSlot
	}
	return schedule.Generate(p, c.Topology.Supers())
}

// Doc is schedule.json: the draw, the run section and the peer graph. Block-only runs have
// no draw, but params.n still feeds the cyclic slot % N proposer.
func (p *Plan) Doc() any {
	run := p.Config.Resolved()
	if p.Assignment != nil {
		return struct {
			*schedule.Assignment
			Run   config.Config `json:"run"`
			Peers [][]int       `json:"peers"`
		}{p.Assignment, run, p.Topology.PeerLists()}
	}
	type params struct {
		N        int   `json:"n"`
		Seed     int64 `json:"seed"`
		NumSlots int   `json:"num_slots"`
	}
	return struct {
		Params params        `json:"params"`
		Slots  []struct{}    `json:"slots"`
		Run    config.Config `json:"run"`
		Peers  [][]int       `json:"peers"`
	}{
		params{len(p.Topology.Nodes), p.Config.Seed, p.Config.NumSlots}, []struct{}{}, run,
		p.Topology.PeerLists(),
	}
}

// Write writes topology.json, schedule.json and config.yaml (the config as given) into dir.
func (p *Plan) Write(dir string) error {
	if err := p.Topology.Save(filepath.Join(dir, "topology.json")); err != nil {
		return err
	}
	doc, err := json.MarshalIndent(p.Doc(), "", "  ")
	if err != nil {
		return err
	}
	if err := writeAtomic(filepath.Join(dir, "schedule.json"), append(doc, '\n')); err != nil {
		return err
	}
	cfg, err := p.Config.YAML()
	if err != nil {
		return err
	}
	return os.WriteFile(filepath.Join(dir, "config.yaml"), cfg, 0o644)
}

func writeAtomic(path string, data []byte) error {
	tmp, err := os.CreateTemp(filepath.Dir(path), "."+filepath.Base(path)+".*.tmp")
	if err != nil {
		return err
	}
	if _, err := tmp.Write(data); err != nil {
		tmp.Close()
		os.Remove(tmp.Name())
		return err
	}
	if err := tmp.Close(); err != nil {
		os.Remove(tmp.Name())
		return err
	}
	return os.Rename(tmp.Name(), path)
}
