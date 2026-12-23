// mautrix-gmessages - A Matrix-Google Messages puppeting bridge.
// Copyright (C) 2026 Tulir Asokan
//
// This program is free software: you can redistribute it and/or modify
// it under the terms of the GNU Affero General Public License as published by
// the Free Software Foundation, either version 3 of the License, or
// (at your option) any later version.
//
// This program is distributed in the hope that it will be useful,
// but WITHOUT ANY WARRANTY; without even the implied warranty of
// MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
// GNU Affero General Public License for more details.
//
// You should have received a copy of the GNU Affero General Public License
// along with this program.  If not, see <https://www.gnu.org/licenses/>.

package connector

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"gopkg.in/yaml.v3"
)

func TestConfigTombstoneMode(t *testing.T) {
	var cfg Config
	assert.NoError(t, yaml.Unmarshal([]byte(`displayname_template: "{{.FullName}}"`), &cfg))
	assert.Equal(t, TombstoneModeAll, cfg.BridgeTombstones, "defaults to all")
	assert.NoError(t, yaml.Unmarshal([]byte("displayname_template: x\nbridge_tombstones: protocol"), &cfg))
	assert.Equal(t, TombstoneModeProtocol, cfg.BridgeTombstones)
	assert.Error(t, yaml.Unmarshal([]byte("displayname_template: x\nbridge_tombstones: some"), &cfg))
}

func TestExampleConfigParses(t *testing.T) {
	var cfg Config
	assert.NoError(t, yaml.Unmarshal([]byte(ExampleConfig), &cfg))
	assert.Equal(t, TombstoneModeAll, cfg.BridgeTombstones)
	assert.True(t, cfg.SIMInTopic)
	assert.False(t, cfg.SplitDMsBySIM)
	assert.False(t, cfg.PhoneAgent.Enabled)
	assert.Equal(t, "prism-gmessages", cfg.PhoneAgent.ReadTopic)
	assert.Equal(t, "gmessages-phone", cfg.PhoneAgent.WriteTopic)
}
