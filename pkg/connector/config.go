package connector

import (
	_ "embed"
	"strings"
	"text/template"
	"time"

	up "go.mau.fi/util/configupgrade"
	"gopkg.in/yaml.v3"
	"maunium.net/go/mautrix/event"
)

//go:embed example-config.yaml
var ExampleConfig string

type Config struct {
	Tor                bool `yaml:"tor"`
	ProxyMedia         bool `yaml:"proxy_media"`
	ProxyE2EE          bool `yaml:"proxy_e2ee"`
	ProxyMessengerLite bool `yaml:"proxy_messenger_lite"`
	ProxyOther         bool `yaml:"proxy_other"`

	MinFullReconnectIntervalSeconds int  `yaml:"min_full_reconnect_interval_seconds"`
	ForceRefreshIntervalSeconds     int  `yaml:"force_refresh_interval_seconds"`
	CacheConnectionState            bool `yaml:"cache_connection_state"`

	DisplaynameTemplate string             `yaml:"displayname_template"`
	displaynameTemplate *template.Template `yaml:"-"`

	// Only affects E2EE chats right now.
	SendPresenceOnTyping bool `yaml:"send_presence_on_typing"`
	PresenceBridging     bool `yaml:"presence_bridging"`
	// PresenceGroupMembers asks for everyone in your groups too, not only 1:1 partners.
	PresenceGroupMembers bool `yaml:"presence_group_members"`
	// PresenceLastActive reports when Meta says someone was last active to a homeserver that keeps
	// an activity log.
	PresenceLastActive    bool `yaml:"presence_last_active"`
	CallNotices           bool `yaml:"call_notices"`
	CallBridging          bool `yaml:"call_bridging"`
	CallBridgingMatrixRTC bool `yaml:"call_bridging_matrixrtc"`
	DisableViewOnce       bool `yaml:"disable_view_once"`
	// ArchiveTag is the room tag that archived Messenger chats get, and that archives them when it is added in
	// Matrix and takes them out of the archive when it is removed. Empty leaves archiving out of the bridge.
	ArchiveTag                event.RoomTag `yaml:"archive_tag"`
	MarketplaceSpace          bool          `yaml:"marketplace_space"`
	LogRedactedLoginResponses bool          `yaml:"log_redacted_login_responses"`
	E2EEBackfill              bool          `yaml:"e2ee_backfill"`
	E2EEHistoryUpload         bool          `yaml:"e2ee_history_upload"`
	NativeMailbox             bool          `yaml:"native_mailbox"`

	ThreadBackfill ThreadBackfillConfig `yaml:"thread_backfill"`

	// CallBridgingFrameEncryptionModule overrides where Messenger's frame-encryption module is loaded from.
	CallBridgingFrameEncryptionModule string `yaml:"call_bridging_frame_encryption_module"`
}

type ThreadBackfillConfig struct {
	BatchCount int           `yaml:"batch_count"`
	BatchDelay time.Duration `yaml:"batch_delay"`
}

type umConfig Config

func (c *Config) UnmarshalYAML(node *yaml.Node) error {
	err := node.Decode((*umConfig)(c))
	if err != nil {
		return err
	}
	return c.PostProcess()
}

func (c *Config) PostProcess() (err error) {
	c.displaynameTemplate, err = template.New("displayname").Parse(c.DisplaynameTemplate)
	return err
}

func upgradeConfig(helper up.Helper) {
	helper.Copy(up.Str, "displayname_template")
	if val, ok := helper.Get(up.Str|up.Null, "mode"); ok && val == "facebook-tor" {
		helper.Set(up.Bool, "true", "tor")
	} else {
		helper.Copy(up.Bool, "tor")
	}
	helper.Copy(up.Bool, "proxy_media")
	helper.Copy(up.Bool, "proxy_e2ee")
	helper.Copy(up.Bool, "proxy_messenger_lite")
	helper.Copy(up.Bool, "proxy_other")
	helper.Copy(up.Int, "min_full_reconnect_interval_seconds")
	helper.Copy(up.Int, "force_refresh_interval_seconds")
	helper.Copy(up.Bool, "cache_connection_state")
	helper.Copy(up.Bool, "send_presence_on_typing")
	helper.Copy(up.Bool, "presence_bridging")
	helper.Copy(up.Bool, "presence_group_members")
	helper.Copy(up.Bool, "presence_last_active")
	helper.Copy(up.Bool, "call_notices")
	helper.Copy(up.Bool, "call_bridging")
	helper.Copy(up.Bool, "call_bridging_matrixrtc")
	helper.Copy(up.Str|up.Null, "call_bridging_frame_encryption_module")
	helper.Copy(up.Bool, "disable_view_once")
	helper.Copy(up.Str|up.Null, "archive_tag")
	helper.Copy(up.Bool, "marketplace_space")
	helper.Copy(up.Bool, "log_redacted_login_responses")
	helper.Copy(up.Bool, "e2ee_backfill")
	helper.Copy(up.Bool, "e2ee_history_upload")
	helper.Copy(up.Bool, "native_mailbox")
	helper.Copy(up.Int, "thread_backfill", "batch_count")
	helper.Copy(up.Str|up.Int, "thread_backfill", "batch_delay")
}

func (m *MetaConnector) GetConfig() (string, any, up.Upgrader) {
	return ExampleConfig, &m.Config, up.SimpleUpgrader(upgradeConfig)
}

type DisplaynameParams struct {
	DisplayName string
	Username    string
	ID          int64
}

func (c *Config) FormatDisplayname(params DisplaynameParams) string {
	var buffer strings.Builder
	_ = c.displaynameTemplate.Execute(&buffer, params)
	return buffer.String()
}
