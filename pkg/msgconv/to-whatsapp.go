// mautrix-meta - A Matrix-Facebook Messenger and Instagram DM puppeting bridge.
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

package msgconv

import (
	"bytes"
	"context"
	"encoding/binary"
	"fmt"
	"image"
	"image/jpeg"
	"net/http"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/rs/zerolog"
	"go.mau.fi/util/ffmpeg"
	"go.mau.fi/util/ptr"
	"go.mau.fi/whatsmeow"
	armadillo "go.mau.fi/whatsmeow/proto"
	"go.mau.fi/whatsmeow/proto/waArmadilloApplication"
	"go.mau.fi/whatsmeow/proto/waArmadilloXMA"
	"go.mau.fi/whatsmeow/proto/waCommon"
	"go.mau.fi/whatsmeow/proto/waConsumerApplication"
	"go.mau.fi/whatsmeow/proto/waMediaTransport"
	"go.mau.fi/whatsmeow/proto/waMsgApplication"
	"google.golang.org/protobuf/proto"
	"maunium.net/go/mautrix/bridgev2"
	"maunium.net/go/mautrix/bridgev2/database"
	"maunium.net/go/mautrix/event"

	"go.mau.fi/mautrix-meta/pkg/metaid"
	"go.mau.fi/mautrix-meta/pkg/msgconv/mediadl"
	"go.mau.fi/mautrix-meta/pkg/msgconv/textfmt"
)

func (mc *MessageConverter) TextToWhatsApp(ctx context.Context, portal *bridgev2.Portal, content *event.MessageEventContent) *waCommon.MessageText {
	text, mentions := mc.HTMLParser.ParseWhatsApp(ctx, content, portal)
	return &waCommon.MessageText{
		Text:         &text,
		MentionedJID: mentions,
	}
}

func (mc *MessageConverter) ToWhatsApp(
	ctx context.Context,
	evt *event.Event,
	content *event.MessageEventContent,
	portal *bridgev2.Portal,
	client *whatsmeow.Client,
	relaybotFormatted bool,
	replyTo *database.Message,
) (armadillo.RealMessageApplicationSub, *waMsgApplication.MessageApplication_Metadata, error) {
	ctx = context.WithValue(ctx, mediadl.ContextKeyWAClient, client)
	ctx = context.WithValue(ctx, mediadl.ContextKeyPortal, portal)

	if evt.Type == event.EventSticker {
		content.MsgType = event.MessageType(event.EventSticker.Type)
	}
	if content.MsgType == event.MsgEmote && !relaybotFormatted {
		content.Body = "/me " + content.Body
		if content.FormattedBody != "" {
			content.FormattedBody = "/me " + content.FormattedBody
		}
	}
	var waContent waConsumerApplication.ConsumerApplication_Content
	var armadilloContent waArmadilloApplication.Armadillo_Content
	switch content.MsgType {
	case event.MsgText, event.MsgNotice, event.MsgEmote:
		waContent.Content = &waConsumerApplication.ConsumerApplication_Content_MessageText{
			MessageText: mc.TextToWhatsApp(ctx, portal, content),
		}
	case event.MsgImage, event.MsgVideo, event.MsgAudio, event.MsgFile, event.MessageType(event.EventSticker.Type):
		reuploaded, fileName, sidecar, err := mc.reuploadMediaToWhatsApp(ctx, evt, content)
		if err != nil {
			return nil, nil, err
		}
		var caption *waCommon.MessageText
		if content.FileName != "" && content.Body != content.FileName {
			caption = mc.TextToWhatsApp(ctx, portal, content)
		} else {
			caption = &waCommon.MessageText{}
		}
		waContent.Content, err = mc.wrapWhatsAppMedia(evt, content, reuploaded, sidecar, caption, fileName)
		if err != nil {
			return nil, nil, err
		}
	case event.MsgLocation:
		lat, long, err := textfmt.ParseGeoURI(content.GeoURI)
		if err != nil {
			return nil, nil, err
		}
		// TODO this is supposed to upload a preview of the map
		armadilloContent.Content = &waArmadilloApplication.Armadillo_Content_ExtendedContentMessage{
			ExtendedContentMessage: &waArmadilloXMA.ExtendedContentMessage{
				TargetID:         proto.String(""),
				TargetType:       waArmadilloXMA.ExtendedContentMessage_MSG_LOCATION_SHARING_V2.Enum(),
				XmaLayoutType:    waArmadilloXMA.ExtendedContentMessage_SINGLE.Enum(),
				OverlayIconGlyph: waArmadilloXMA.ExtendedContentMessage_NONE.Enum(),
				Ctas: []*waArmadilloXMA.ExtendedContentMessage_CTA{{
					ButtonType: waArmadilloXMA.ExtendedContentMessage_OPEN_NATIVE.Enum(),
					NativeURL:  proto.String(fmt.Sprintf("messenger://location_share?lat=%.6f&long=%.6f", lat, long)),
				}},
				TitleText:    proto.String("Shared location"),
				SubtitleText: proto.String(""),
			},
		}
	default:
		return nil, nil, fmt.Errorf("%w %s", bridgev2.ErrUnsupportedMessageType, content.MsgType)
	}
	var meta waMsgApplication.MessageApplication_Metadata
	if replyTo != nil {
		messageID, ok := metaid.ParseMessageID(replyTo.ID).(metaid.ParsedWAMessageID)
		if ok {
			meta.QuotedMessage = &waMsgApplication.MessageApplication_Metadata_QuotedMessage{
				StanzaID: proto.String(messageID.ID),
				// TODO: this is hacky since it hardcodes the server
				// TODO 2: should this be included for DMs?
				Participant: proto.String(messageID.Sender.String()),
				Payload:     nil,
			}
		}
	}
	var disappearTimer time.Duration
	if content.BeeperDisappearingTimer != nil {
		disappearTimer = content.BeeperDisappearingTimer.Timer.Duration
	} else if portal.Disappear.Timer != 0 {
		disappearTimer = portal.Disappear.Timer
	}
	// A chat that has had a timer set keeps sending its setting, also when it is off: that is how a chat
	// where the timer was turned off from Matrix tells the other side.
	if settingTS := portal.Metadata.(*metaid.PortalMetadata).EphemeralSettingTimestamp; disappearTimer > 0 || settingTS != 0 {
		meta.Ephemeral = ephemeralSettingMetadata(disappearTimer, settingTS)
	}
	if waContent.Content != nil {
		waConsumerApp := &waConsumerApplication.ConsumerApplication{
			Payload: &waConsumerApplication.ConsumerApplication_Payload{
				Payload: &waConsumerApplication.ConsumerApplication_Payload_Content{
					Content: &waContent,
				},
			},
			Metadata: nil,
		}
		return waConsumerApp, &meta, nil
	} else if armadilloContent.Content != nil {
		armadilloApp := &waArmadilloApplication.Armadillo{
			Payload: &waArmadilloApplication.Armadillo_Payload{
				Payload: &waArmadilloApplication.Armadillo_Payload_Content{
					Content: &armadilloContent,
				},
			},
			Metadata: nil,
		}
		return armadilloApp, &meta, nil
	} else {
		return nil, nil, fmt.Errorf("internal error: no content set")
	}
}

func clampTo400(w, h int) (int, int) {
	if w > 400 {
		h = h * 400 / w
		w = 400
	}
	if h > 400 {
		w = w * 400 / h
		h = 400
	}
	return w, h
}

const pngHeader = "\x89PNG\r\n\x1a\n"

func trimPNGTrailer(ctx context.Context, data []byte) []byte {
	if !bytes.HasPrefix(data, []byte(pngHeader)) {
		return data
	}
	for pos := 8; pos+12 <= len(data); {
		length := int(binary.BigEndian.Uint32(data[pos : pos+4]))
		end := pos + 12 + length
		if end > len(data) || end <= pos || length < 0 {
			break
		}
		if string(data[pos+4:pos+8]) == "IEND" {
			if length != 0 {
				break
			}
			if end < len(data) {
				zerolog.Ctx(ctx).Debug().
					Int("trailer_size", len(data)-end).
					Msg("Removed trailing data after png IEND")
			}
			return data[:end]
		}
		pos = end
	}
	return data
}

// animatedStickerSize is the square box WhatsApp/Messenger stickers use.
const animatedStickerSize = 512

// maxAnimatedStickerSize is about what WhatsApp-family clients accept for an animated sticker.
const maxAnimatedStickerSize = 500 * 1024

// animatedWebPArgs turn a video or GIF into a looping, silent 512px animated WebP sticker.
func animatedWebPArgs(fps, quality int) []string {
	return []string{
		"-vf", fmt.Sprintf("scale=512:512:force_original_aspect_ratio=decrease:flags=lanczos,pad=512:512:-1:-1:color=0x00000000,fps=%d", fps),
		"-c:v", "libwebp", "-lossless", "0", "-q:v", strconv.Itoa(quality), "-loop", "0", "-an", "-vsync", "0",
	}
}

func isAnimatedStickerSource(mimeType string) bool {
	return mimeType == "video/webm" || mimeType == "video/mp4" || mimeType == "image/gif"
}

func (mc *MessageConverter) reuploadMediaToWhatsApp(ctx context.Context, evt *event.Event, content *event.MessageEventContent) (*waMediaTransport.WAMediaTransport, string, []byte, error) {
	mimeType := content.Info.MimeType
	fileName := content.FileName
	if fileName == "" {
		fileName = content.Body
	}
	data, err := mc.Bridge.Bot.DownloadMedia(ctx, content.URL, content.File)
	if err != nil {
		return nil, "", nil, fmt.Errorf("%w: %w", bridgev2.ErrMediaDownloadFailed, err)
	}
	if mimeType == "" {
		mimeType = http.DetectContentType(data)
	}
	if content.MSC3245Voice != nil && mimeType != "audio/mp4" && ffmpeg.Supported() {
		data, err = ffmpeg.ConvertBytes(ctx, data, ".m4a", []string{"-f", "ogg"}, []string{"-c:a", "aac"}, mimeType)
		if err != nil {
			return nil, "", nil, fmt.Errorf("%w voice message to m4a: %w", bridgev2.ErrMediaConvertFailed, err)
		}
		mimeType = "audio/mp4"
		fileName += ".m4a"
	}
	if content.MsgType == event.MessageType(event.EventSticker.Type) && isAnimatedStickerSource(mimeType) && ffmpeg.Supported() {
		source := data
		data, err = ffmpeg.ConvertBytes(ctx, source, ".webp", []string{}, animatedWebPArgs(24, 70), mimeType)
		if err == nil && len(data) > maxAnimatedStickerSize {
			// WhatsApp-family clients reject animated stickers over ~500 KB.
			data, err = ffmpeg.ConvertBytes(ctx, source, ".webp", []string{}, animatedWebPArgs(15, 40), mimeType)
		}
		if err != nil {
			return nil, "", nil, fmt.Errorf("%w animated sticker to webp: %w", bridgev2.ErrMediaConvertFailed, err)
		}
		mimeType = "image/webp"
		fileName = strings.TrimSuffix(fileName, filepath.Ext(fileName)) + ".webp"
		content.Info.Width, content.Info.Height = animatedStickerSize, animatedStickerSize
	}
	if content.MsgType == event.MsgImage && mimeType == "image/png" {
		// Messenger Android gets angry about trailing data after the IEND chunk
		data = trimPNGTrailer(ctx, data)
	}
	if content.MsgType == event.MsgImage && content.Info.Width == 0 {
		cfg, _, _ := image.DecodeConfig(bytes.NewReader(data))
		content.Info.Width, content.Info.Height = cfg.Width, cfg.Height
	}
	// Facebook is weird and wants gifs to be sent in a VideoMessage (but not as a video/mp4)
	if content.MsgType == event.MsgImage && mimeType == "image/gif" {
		content.MsgType = event.MsgVideo
		content.Info.MauGIF = true
	}
	mediaType := msgToMediaType(content.MsgType)
	client := ctx.Value(mediadl.ContextKeyWAClient).(*whatsmeow.Client)
	isVideo := content.MsgType == event.MsgVideo && mimeType != "image/gif"
	uploaded, err := client.Upload(ctx, data, mediaType)
	if err != nil {
		return nil, "", nil, fmt.Errorf("%w: %w", bridgev2.ErrMediaReuploadFailed, err)
	}
	w, h := clampTo400(content.Info.Width, content.Info.Height)
	if w == 0 && content.MsgType == event.MsgImage {
		w, h = 400, 400
	}
	thumbnail := &waMediaTransport.WAMediaTransport_Ancillary_Thumbnail{
		ThumbnailWidth:  proto.Uint32(uint32(w)),
		ThumbnailHeight: proto.Uint32(uint32(h)),
	}
	fileLength := proto.Uint64(uint64(len(data)))
	if isVideo {
		fileLength = nil
		thumbData, thumbW, thumbH, err := mc.getVideoThumbnail(ctx, content, data, mimeType)
		if err != nil {
			zerolog.Ctx(ctx).Warn().Err(err).Msg("Failed to get video thumbnail")
		} else if thumbUploaded, err := client.Upload(ctx, thumbData, whatsmeow.MediaImage); err != nil {
			zerolog.Ctx(ctx).Warn().Err(err).Msg("Failed to upload video thumbnail")
		} else {
			thumbnail = &waMediaTransport.WAMediaTransport_Ancillary_Thumbnail{
				DownloadableThumbnail: &waMediaTransport.WAMediaTransport_Ancillary_Thumbnail_DownloadableThumbnail{
					FileSHA256:        thumbUploaded.FileSHA256,
					FileEncSHA256:     thumbUploaded.FileEncSHA256,
					DirectPath:        &thumbUploaded.DirectPath,
					MediaKey:          thumbUploaded.MediaKey,
					MediaKeyTimestamp: proto.Int64(time.Now().Unix()),
					ObjectID:          &thumbUploaded.ObjectID,
				},
				ThumbnailWidth:  proto.Uint32(uint32(thumbW)),
				ThumbnailHeight: proto.Uint32(uint32(thumbH)),
			}
		}
	}
	mediaTransport := &waMediaTransport.WAMediaTransport{
		Integral: &waMediaTransport.WAMediaTransport_Integral{
			FileSHA256:        uploaded.FileSHA256,
			MediaKey:          uploaded.MediaKey,
			FileEncSHA256:     uploaded.FileEncSHA256,
			DirectPath:        &uploaded.DirectPath,
			MediaKeyTimestamp: proto.Int64(time.Now().Unix()),
		},
		Ancillary: &waMediaTransport.WAMediaTransport_Ancillary{
			FileLength: fileLength,
			Mimetype:   &mimeType,
			// This field is extremely required for some reason.
			// Messenger iOS & Android will refuse to display the media if it's not present.
			// iOS also requires that width and height are non-empty.
			Thumbnail: thumbnail,
			ObjectID:  &uploaded.ObjectID,
		},
	}
	var sidecar []byte
	if isVideo {
		sidecar = uploaded.StreamingSidecar
	}
	return mediaTransport, fileName, sidecar, nil
}

func (mc *MessageConverter) getVideoThumbnail(ctx context.Context, content *event.MessageEventContent, data []byte, mimeType string) ([]byte, int, int, error) {
	if content.Info.ThumbnailURL != "" || content.Info.ThumbnailFile != nil {
		thumbData, err := mc.Bridge.Bot.DownloadMedia(ctx, content.Info.ThumbnailURL, content.Info.ThumbnailFile)
		if err != nil {
			zerolog.Ctx(ctx).Warn().Err(err).Msg("Failed to download video thumbnail, falling back to generating one")
		} else if img, format, err := image.Decode(bytes.NewReader(thumbData)); err != nil {
			zerolog.Ctx(ctx).Warn().Err(err).Msg("Failed to decode video thumbnail, falling back to generating one")
		} else if format == "jpeg" {
			return thumbData, img.Bounds().Dx(), img.Bounds().Dy(), nil
		} else {
			var buf bytes.Buffer
			err = jpeg.Encode(&buf, img, &jpeg.Options{Quality: jpeg.DefaultQuality})
			if err != nil {
				return nil, 0, 0, fmt.Errorf("failed to re-encode video thumbnail: %w", err)
			}
			return buf.Bytes(), img.Bounds().Dx(), img.Bounds().Dy(), nil
		}
	}
	if !ffmpeg.Supported() {
		return nil, 0, 0, fmt.Errorf("no thumbnail in event and ffmpeg is not available")
	}
	demuxer := ffmpeg.DemuxerFromMime(mimeType)
	if demuxer == "" {
		return nil, 0, 0, fmt.Errorf("no demuxer found for mimetype %s", mimeType)
	}
	thumbData, err := ffmpeg.ConvertBytes(ctx, data, ".jpg", []string{"-f", demuxer}, []string{"-frames:v", "1", "-vf", "scale='if(gt(iw,ih),min(960,iw),-2)':'if(gt(iw,ih),-2,min(960,ih))'", "-update", "1", "-f", "image2"}, mimeType)
	if err != nil {
		return nil, 0, 0, fmt.Errorf("failed to extract first frame: %w", err)
	}
	cfg, _, err := image.DecodeConfig(bytes.NewReader(thumbData))
	if err != nil {
		return nil, 0, 0, fmt.Errorf("failed to decode generated thumbnail: %w", err)
	}
	return thumbData, cfg.Width, cfg.Height, nil
}

func (mc *MessageConverter) wrapWhatsAppMedia(
	evt *event.Event,
	content *event.MessageEventContent,
	reuploaded *waMediaTransport.WAMediaTransport,
	sidecar []byte,
	caption *waCommon.MessageText,
	fileName string,
) (output waConsumerApplication.ConsumerApplication_Content_Content, err error) {
	switch content.MsgType {
	case event.MsgImage:
		imageMsg := &waConsumerApplication.ConsumerApplication_ImageMessage{
			Caption: caption,
		}
		err = imageMsg.Set(&waMediaTransport.ImageTransport{
			Integral: &waMediaTransport.ImageTransport_Integral{
				Transport: reuploaded,
			},
			Ancillary: &waMediaTransport.ImageTransport_Ancillary{
				Height: proto.Uint32(uint32(content.Info.Height)),
				Width:  proto.Uint32(uint32(content.Info.Width)),
			},
		})
		output = &waConsumerApplication.ConsumerApplication_Content_ImageMessage{ImageMessage: imageMsg}
	case event.MessageType(event.EventSticker.Type):
		stickerMsg := &waConsumerApplication.ConsumerApplication_StickerMessage{}
		err = stickerMsg.Set(&waMediaTransport.StickerTransport{
			Integral: &waMediaTransport.StickerTransport_Integral{
				Transport: reuploaded,
			},
			Ancillary: &waMediaTransport.StickerTransport_Ancillary{
				Height: proto.Uint32(uint32(content.Info.Height)),
				Width:  proto.Uint32(uint32(content.Info.Width)),
			},
		})
		output = &waConsumerApplication.ConsumerApplication_Content_StickerMessage{StickerMessage: stickerMsg}
	case event.MsgVideo:
		videoMsg := &waConsumerApplication.ConsumerApplication_VideoMessage{
			Caption: caption,
		}
		var seconds *uint32
		if content.Info.Duration != 0 {
			seconds = proto.Uint32(uint32((content.Info.Duration + 999) / 1000))
		}
		err = videoMsg.Set(&waMediaTransport.VideoTransport{
			Integral: &waMediaTransport.VideoTransport_Integral{
				Transport: reuploaded,
			},
			Ancillary: &waMediaTransport.VideoTransport_Ancillary{
				Height:      proto.Uint32(uint32(content.Info.Height)),
				Width:       proto.Uint32(uint32(content.Info.Width)),
				Seconds:     seconds,
				Caption:     caption,
				GifPlayback: proto.Bool(content.Info.MauGIF),
				Sidecar:     sidecar,
				IsHd:        proto.Bool(false),
			},
		})
		output = &waConsumerApplication.ConsumerApplication_Content_VideoMessage{VideoMessage: videoMsg}
	case event.MsgAudio:
		_, isVoice := evt.Content.Raw["org.matrix.msc3245.voice"]
		waveform, duration := mediadl.GetAudioInfo(content)
		audioMsg := &waConsumerApplication.ConsumerApplication_AudioMessage{
			PTT: &isVoice,
		}
		err = audioMsg.Set(&waMediaTransport.AudioTransport{
			Integral: &waMediaTransport.AudioTransport_Integral{
				Transport: reuploaded,
			},
			Ancillary: &waMediaTransport.AudioTransport_Ancillary{
				Seconds:  proto.Uint32(uint32(duration / 1000)),
				Waveform: waveform,
			},
		})
		output = &waConsumerApplication.ConsumerApplication_Content_AudioMessage{AudioMessage: audioMsg}
	case event.MsgFile:
		documentMsg := &waConsumerApplication.ConsumerApplication_DocumentMessage{
			FileName: &fileName,
		}
		err = documentMsg.Set(&waMediaTransport.DocumentTransport{
			Integral: &waMediaTransport.DocumentTransport_Integral{
				Transport: reuploaded,
			},
			Ancillary: &waMediaTransport.DocumentTransport_Ancillary{},
		})
		output = &waConsumerApplication.ConsumerApplication_Content_DocumentMessage{DocumentMessage: documentMsg}
	}
	return
}

func msgToMediaType(msgType event.MessageType) whatsmeow.MediaType {
	switch msgType {
	case event.MsgImage, event.MessageType(event.EventSticker.Type):
		return whatsmeow.MediaImage
	case event.MsgVideo:
		return whatsmeow.MediaVideo
	case event.MsgAudio:
		return whatsmeow.MediaAudio
	case event.MsgFile:
		fallthrough
	default:
		return whatsmeow.MediaDocument
	}
}

// ephemeralSettingMetadata is the disappearing message setting that every message of an encrypted chat carries
// in its metadata. Native clients don't use the sender or seen based types, so neither does the bridge.
func ephemeralSettingMetadata(timer time.Duration, settingTS int64) *waMsgApplication.MessageApplication_Metadata_ChatEphemeralSetting {
	var ephemeralityType waMsgApplication.MessageApplication_EphemeralSetting_EphemeralityType
	return &waMsgApplication.MessageApplication_Metadata_ChatEphemeralSetting{
		ChatEphemeralSetting: &waMsgApplication.MessageApplication_EphemeralSetting{
			EphemeralExpiration:       proto.Uint32(uint32(timer.Seconds())),
			EphemeralSettingTimestamp: ptr.NonZero(settingTS),
			EphemeralityType:          &ephemeralityType,
		},
	}
}
