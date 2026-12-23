// mautrix-gmessages - A Matrix-Google Messages puppeting bridge.
// Copyright (C) 2024 Tulir Asokan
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
	_ "embed"
	"fmt"
	"strings"
	"text/template"
	"time"

	up "go.mau.fi/util/configupgrade"
	"gopkg.in/yaml.v3"
)

//go:embed example-config.yaml
var ExampleConfig string

type DeviceMetaConfig struct {
	OS      string `yaml:"os"`
	Browser string `yaml:"browser"`
	Type    string `yaml:"type"`
}

type Config struct {
	DisplaynameTemplate      string           `yaml:"displayname_template"`
	DeviceMeta               DeviceMetaConfig `yaml:"device_meta"`
	AggressiveReconnect      bool             `yaml:"aggressive_reconnect"`
	AutoReactivate           bool             `yaml:"auto_reactivate"`
	InitialChatSyncCount     int              `yaml:"initial_chat_sync_count"`
	InitialArchiveSyncCount  int              `yaml:"initial_archive_sync_count"`
	DeterministicIDPrefix    bool             `yaml:"deterministic_id_prefix"`
	PingInterval             time.Duration    `yaml:"ping_interval"`
	AlertTimeoutCount        int              `yaml:"alert_timeout_count"`
	DataReceiveCheckInterval time.Duration    `yaml:"data_receive_check_interval"`
	HackyStallDetect         bool             `yaml:"hacky_stall_detect"`
	RequireBotGuard          bool             `yaml:"require_botguard"`

	BridgeTombstones TombstoneMode    `yaml:"bridge_tombstones"`
	SIMInTopic       bool             `yaml:"sim_in_topic"`
	SplitDMsBySIM    bool             `yaml:"split_dms_by_sim"`
	PhoneAgent       PhoneAgentConfig `yaml:"phone_agent"`

	displaynameTemplate *template.Template `yaml:"-"`
}

// TombstoneMode decides which tombstones (conversation events like protocol switches) are bridged.
type TombstoneMode string

const (
	TombstoneModeAll      TombstoneMode = "all"
	TombstoneModeProtocol TombstoneMode = "protocol"
	TombstoneModeNone     TombstoneMode = "none"
)

type umConfig Config

func (c *Config) UnmarshalYAML(node *yaml.Node) error {
	err := node.Decode((*umConfig)(c))
	if err != nil {
		return err
	}

	c.displaynameTemplate, err = template.New("displayname").Parse(c.DisplaynameTemplate)
	if err != nil {
		return err
	}
	switch c.BridgeTombstones {
	case "":
		c.BridgeTombstones = TombstoneModeAll
	case TombstoneModeAll, TombstoneModeProtocol, TombstoneModeNone:
	default:
		return fmt.Errorf("invalid bridge_tombstones value %q (expected all, protocol or none)", c.BridgeTombstones)
	}
	return nil
}

// PhoneAgentConfig configures the optional link to an agent on the phone (Prism) over ntfy.
// See docs/sims-and-phone-agent.md for the message contract.
type PhoneAgentConfig struct {
	Enabled            bool   `yaml:"enabled"`
	NtfyURL            string `yaml:"ntfy_url"`
	ReadTopic          string `yaml:"read_topic"`
	WriteTopic         string `yaml:"write_topic"`
	Token              string `yaml:"token"`
	Phone              string `yaml:"phone"`
	DefaultCountryCode string `yaml:"default_country_code"`
}

type DisplaynameTemplateArgs struct {
	PhoneNumber string
	FullName    string
	FirstName   string
}

func (bc *Config) FormatDisplayname(phone, fullName, firstName string) string {
	var buf strings.Builder
	_ = bc.displaynameTemplate.Execute(&buf, DisplaynameTemplateArgs{
		PhoneNumber: phone,
		FullName:    fullName,
		FirstName:   firstName,
	})
	return buf.String()
}

func (gc *GMConnector) GetConfig() (example string, data any, upgrader up.Upgrader) {
	return ExampleConfig, &gc.Config, up.SimpleUpgrader(upgradeConfig)
}

func upgradeConfig(helper up.Helper) {
	helper.Copy(up.Str, "displayname_template")
	helper.Copy(up.Str, "device_meta", "os")
	helper.Copy(up.Str, "device_meta", "browser")
	helper.Copy(up.Str, "device_meta", "type")
	helper.Copy(up.Bool, "aggressive_reconnect")
	helper.Copy(up.Bool, "auto_reactivate")
	helper.Copy(up.Int, "initial_chat_sync_count")
	helper.Copy(up.Int, "initial_archive_sync_count")
	helper.Copy(up.Str|up.Int, "ping_interval")
	helper.Copy(up.Int, "alert_timeout_count")
	helper.Copy(up.Str|up.Int, "data_receive_check_interval")
	helper.Copy(up.Bool, "hacky_stall_detect")
	helper.Copy(up.Bool, "require_botguard")
	helper.Copy(up.Str, "bridge_tombstones")
	helper.Copy(up.Bool, "sim_in_topic")
	helper.Copy(up.Bool, "split_dms_by_sim")
	helper.Copy(up.Bool, "phone_agent", "enabled")
	helper.Copy(up.Str, "phone_agent", "ntfy_url")
	helper.Copy(up.Str, "phone_agent", "read_topic")
	helper.Copy(up.Str, "phone_agent", "write_topic")
	helper.Copy(up.Str|up.Null, "phone_agent", "token")
	helper.Copy(up.Str|up.Null, "phone_agent", "phone")
	helper.Copy(up.Str|up.Null, "phone_agent", "default_country_code")
}
