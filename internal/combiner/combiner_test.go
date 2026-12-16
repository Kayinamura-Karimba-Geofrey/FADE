package combiner

import (
	"testing"

	"github.com/Kayinamura-Karimba-Geofrey/FADE/internal/rules"
)

func TestExplicitZeroWeights(t *testing.T) {
	score := 60
	for _, tc := range []struct {
		rule, model float64
		want        int
	}{{1, 0, 20}, {0, 1, 60}, {0, 0, 38}} {
		rs := &rules.RuleSet{Combiner: rules.Combiner{RuleWeight: tc.rule, MLWeight: tc.model}}
		got, _ := CombineTyped(rs, &rules.Result{RuleScore: 20, RuleAction: rules.Allow}, rules.MLResult{Status: rules.MLOK, MLScore: &score})
		if got != tc.want {
			t.Errorf("%+v got %d", tc, got)
		}
	}
}
