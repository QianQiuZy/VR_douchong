import base64
import binascii
import dataclasses
import json
import logging
from typing import *

import pure_protobuf.annotations as pb_anno
import pure_protobuf.message as pb_msg

from . import pb

logger = logging.getLogger(__name__)

__all__ = (
    'CommonNoticeDanmakuMessage',
    'DanmakuMessage',
    'GiftMessage',
    'GuardBuyMessage',
    'HeartbeatMessage',
    'InteractWordMessage',
    'InteractWordV2Message',
    'PopularityRedPocketV2NewMessage',
    'RoomEventMessage',
    'SendGiftV2DecodeError',
    'SendGiftV2Message',
    'SuperChatDeleteMessage',
    'SuperChatMessage',
)


@dataclasses.dataclass
class HeartbeatMessage:
    """
    心跳消息
    """

    popularity: int = 0
    """人气值，已废弃"""

    @classmethod
    def from_command(cls, data: dict):
        return cls(
            popularity=data['popularity'],
        )


@dataclasses.dataclass
class RoomEventMessage:
    """Web 房间通知。data 保留原始 JSON 类型，raw 保留带后缀的命令和全部顶层字段。"""

    cmd: str
    data: Any
    room_id: Optional[int]
    send_time: Optional[int]
    msg_id: Optional[str]
    raw: dict = dataclasses.field(repr=False)

    @classmethod
    def from_command(cls, command: dict):
        cmd = command['cmd'].partition(':')[0]
        if 'data' in command:
            data = command['data']
        else:
            # SYS_MSG 和 ROOM_SKIN_MSG 直接把消息字段放在顶层。
            data = {key: value for key, value in command.items() if key != 'cmd'}

        room_id = command.get('room_id', command.get('roomid'))
        if room_id is None and isinstance(data, dict):
            room_id = data.get('room_id', data.get('roomid'))
        if isinstance(room_id, str) and room_id.isascii() and room_id.isdecimal():
            try:
                room_id = int(room_id)
            except ValueError:
                room_id = None
        return cls(
            cmd=cmd,
            data=data,
            room_id=room_id if type(room_id) is int else None,
            send_time=command.get('send_time'),
            msg_id=command.get('msg_id'),
            raw=command,
        )


@dataclasses.dataclass
class PopularityRedPocketV2NewMessage:
    """POPULARITY_RED_POCKET_V2_NEW, preserving protocol prices and seconds."""

    lot_id: int = 0
    start_time: int = 0
    current_time: int = 0
    wait_num: int = 0
    wait_num_v2: int = 0
    uid: int = 0
    uname: str = ''
    action: str = ''
    num: int = 1
    gift_id: int = 0
    gift_name: str = ''
    price: int = 0
    name_color: str = ''
    medal_info: Optional[dict] = None
    wealth_level: int = 0
    group_medal: Optional[dict] = None
    is_mystery: bool = False
    sender_info: Optional[dict] = None
    gift_icon: str = ''
    rp_type: int = 0

    @property
    def pocket_type(self) -> Optional[str]:
        return {0: 'gift', 2: 'guard', 3: 'battery'}.get(self.rp_type)

    @property
    def guard_num(self) -> Optional[int]:
        if self.rp_type != 2:
            return None
        return {9805: 5, 19610: 10, 39220: 20, 98050: 50}.get(self.price)

    @property
    def battery_num(self) -> Optional[int]:
        return self.price if self.rp_type == 3 else None

    @property
    def gift_num(self) -> Optional[int]:
        return self.price if self.rp_type == 0 else None

    @classmethod
    def from_command(cls, data: dict):
        if not isinstance(data, dict):
            raise ValueError('Invalid red pocket payload')
        for key in ('lot_id', 'start_time', 'rp_type', 'price'):
            value = data.get(key)
            minimum = 1 if key in ('lot_id', 'start_time') else 0
            if type(value) is not int or value < minimum:
                raise ValueError('Invalid red pocket field: ' + key)
        return cls(
            lot_id=data['lot_id'], start_time=data['start_time'],
            current_time=data.get('current_time', 0), wait_num=data.get('wait_num', 0),
            wait_num_v2=data.get('wait_num_v2', 0), uid=data.get('uid', 0),
            uname=data.get('uname', ''), action=data.get('action', ''),
            num=data.get('num', 1), gift_id=data.get('gift_id', 0),
            gift_name=data.get('gift_name', ''), price=data['price'],
            name_color=data.get('name_color', ''), medal_info=data.get('medal_info'),
            wealth_level=data.get('wealth_level', 0), group_medal=data.get('group_medal'),
            is_mystery=data.get('is_mystery', False), sender_info=data.get('sender_info'),
            gift_icon=data.get('gift_icon', ''), rp_type=data['rp_type'],
        )


@dataclasses.dataclass
class DanmakuMessage:
    """
    弹幕消息
    """

    mode: int = 0
    """弹幕显示模式（滚动、顶部、底部）"""
    font_size: int = 0
    """字体尺寸"""
    color: int = 0
    """颜色"""
    timestamp: int = 0
    """时间戳（毫秒）"""
    rnd: int = 0
    """随机数，前端叫作弹幕ID，可能是去重用的"""
    uid_crc32: str = ''
    """用户ID文本的CRC32"""
    msg_type: int = 0
    """是否礼物弹幕（节奏风暴）"""
    bubble: int = 0
    """右侧评论栏气泡"""
    dm_type: int = 0
    """弹幕类型，0文本，1表情，2语音"""
    emoticon_options: Union[dict, str] = ''
    """表情参数"""
    voice_config: Union[dict, str] = ''
    """语音参数"""
    mode_info: dict = dataclasses.field(default_factory=dict)
    """一些附加参数"""
    is_mirror: bool = False
    """是否跨房弹幕"""

    msg: str = ''
    """弹幕内容"""

    uid: int = 0
    """用户ID"""
    uname: str = ''
    """用户名"""
    face: str = ''
    """用户头像URL"""
    admin: int = 0
    """是否房管"""
    vip: int = 0
    """是否月费老爷"""
    svip: int = 0
    """是否年费老爷"""
    urank: int = 0
    """用户身份，用来判断是否正式会员，猜测非正式会员为5000，正式会员为10000"""
    mobile_verify: int = 0
    """是否绑定手机"""
    uname_color: str = ''
    """用户名颜色"""

    medal_level: int = 0
    """勋章等级"""
    medal_name: str = ''
    """勋章名"""
    runame: str = ''
    """勋章房间主播名"""
    medal_room_id: int = 0
    """勋章房间ID"""
    mcolor: int = 0
    """勋章颜色"""
    special_medal: str = ''
    """特殊勋章"""

    user_level: int = 0
    """用户等级"""
    ulevel_color: int = 0
    """用户等级颜色"""
    ulevel_rank: str = ''
    """用户等级排名，>50000时为'>50000'"""

    old_title: str = ''
    """旧头衔"""
    title: str = ''
    """头衔"""

    privilege_type: int = 0
    """舰队类型，0非舰队，1总督，2提督，3舰长"""

    wealth_level: int = 0
    """荣耀等级"""

    @classmethod
    def from_command(cls, info: list):
        mode_info = info[0][15]
        try:
            face = mode_info['user']['base']['face']
        except (TypeError, KeyError):
            face = ''

        if len(info[3]) != 0:
            medal_level = info[3][0]
            medal_name = info[3][1]
            runame = info[3][2]
            medal_room_id = info[3][3]
            mcolor = info[3][4]
            special_medal = info[3][5]
        else:
            medal_level = 0
            medal_name = ''
            runame = ''
            medal_room_id = 0
            mcolor = 0
            special_medal = 0

        if len(info[5]) != 0:
            old_title = info[5][0]
            title = info[5][1]
        else:
            old_title = ''
            title = ''

        return cls(
            mode=info[0][1],
            font_size=info[0][2],
            color=info[0][3],
            timestamp=info[0][4],
            rnd=info[0][5],
            uid_crc32=info[0][7],
            msg_type=info[0][9],
            bubble=info[0][10],
            dm_type=info[0][12],
            emoticon_options=info[0][13],
            voice_config=info[0][14],
            mode_info=mode_info,

            msg=info[1],

            uid=info[2][0],
            uname=info[2][1],
            face=face,
            admin=info[2][2],
            vip=info[2][3],
            svip=info[2][4],
            urank=info[2][5],
            mobile_verify=info[2][6],
            uname_color=info[2][7],

            medal_level=medal_level,
            medal_name=medal_name,
            runame=runame,
            medal_room_id=medal_room_id,
            mcolor=mcolor,
            special_medal=special_medal,

            user_level=info[4][0],
            ulevel_color=info[4][2],
            ulevel_rank=info[4][3],

            old_title=old_title,
            title=title,

            privilege_type=info[7],

            wealth_level=info[16][0],
        )

    @property
    def emoticon_options_dict(self) -> dict:
        """
        示例：

        ```
        {'bulge_display': 0, 'emoticon_unique': 'official_13', 'height': 60, 'in_player_area': 1, 'is_dynamic': 1,
         'url': 'https://i0.hdslb.com/bfs/live/a98e35996545509188fe4d24bd1a56518ea5af48.png', 'width': 183}
         ```
        """
        if isinstance(self.emoticon_options, dict):
            return self.emoticon_options
        try:
            return json.loads(self.emoticon_options)
        except (json.JSONDecodeError, TypeError):
            return {}

    @property
    def voice_config_dict(self) -> dict:
        """
        示例：

        ```
        {'voice_url': 'https%3A%2F%2Fboss.hdslb.com%2Flive-dm-voice%2Fb5b26e48b556915cbf3312a59d3bb2561627725945.wav
         %3FX-Amz-Algorithm%3DAWS4-HMAC-SHA256%26X-Amz-Credential%3D2663ba902868f12f%252F20210731%252Fshjd%252Fs3%25
         2Faws4_request%26X-Amz-Date%3D20210731T100545Z%26X-Amz-Expires%3D600000%26X-Amz-SignedHeaders%3Dhost%26
         X-Amz-Signature%3D114e7cb5ac91c72e231c26d8ca211e53914722f36309b861a6409ffb20f07ab8',
         'file_format': 'wav', 'text': '汤，下午好。', 'file_duration': 1}
         ```
        """
        if isinstance(self.voice_config, dict):
            return self.voice_config
        try:
            return json.loads(self.voice_config)
        except (json.JSONDecodeError, TypeError):
            return {}

    @property
    def extra_dict(self) -> dict:
        """
        示例：

        ```
        {'send_from_me': False, 'mode': 0, 'color': 14893055, 'dm_type': 0, 'font_size': 25, 'player_mode': 4,
        'show_player_type': 0, 'content': '确实', 'user_hash': '2904574201', 'emoticon_unique': '', 'bulge_display': 0,
        'recommend_score': 5, 'main_state_dm_color': '', 'objective_state_dm_color': '', 'direction': 0,
        'pk_direction': 0, 'quartet_direction': 0, 'anniversary_crowd': 0, 'yeah_space_type': '', 'yeah_space_url': '',
        'jump_to_url': '', 'space_type': '', 'space_url': '', 'animation': {}, 'emots': None, 'is_audited': False,
        'id_str': '6fa9959ab8feabcd1b337aa5066768334027', 'icon': None, 'show_reply': True, 'reply_mid': 0,
        'reply_uname': '', 'reply_uname_color': '', 'reply_is_mystery': False, 'reply_type_enum': 0, 'hit_combo': 0,
        'esports_jump_url': ''}
        ```
        """
        try:
            extra = self.mode_info['extra']
            if isinstance(extra, dict):
                return extra
            return json.loads(extra)
        except (KeyError, json.JSONDecodeError, TypeError):
            return {}


@dataclasses.dataclass
class GiftMessage:
    """
    礼物消息
    """

    gift_name: str = ''
    """礼物名"""
    num: int = 0
    """数量"""
    uname: str = ''
    """用户名"""
    face: str = ''
    """用户头像URL"""
    guard_level: int = 0
    """舰队等级，0非舰队，1总督，2提督，3舰长"""
    uid: int = 0
    """用户ID"""
    timestamp: int = 0
    """时间戳"""
    gift_id: int = 0
    """礼物ID"""
    gift_type: int = 0
    """礼物类型（未知）"""
    gift_img_basic: str = ''
    """图标URL"""
    action: str = ''
    """目前遇到的有'喂食'、'赠送'"""
    price: int = 0
    """礼物单价瓜子数"""
    rnd: str = ''
    """上游随机字段，可能在多笔交易间复用"""
    coin_type: str = ''
    """瓜子类型，'silver'或'gold'，1000金瓜子 = 1元"""
    total_coin: int = 0
    """总瓜子数"""
    total_price: int = 0
    """转义后的总价：盲盒用 price*num；非盲盒等于 total_coin"""
    tid: str = ''
    """可能是事务ID，有时和rnd相同"""
    medal_level: int = 0
    """勋章等级"""
    medal_name: str = ''
    """勋章名"""
    medal_room_id: int = 0
    """勋章房间ID，未登录时是0"""
    medal_ruid: int = 0
    """勋章主播ID"""

    is_blind_box: Optional[bool] = None
    """明确的盲盒标记；None 兼容未经过协议解析的旧调用方"""
    blind_cost_coin: Optional[int] = None
    """盲盒总成本（瓜子），独立于礼物流水；None 表示成本未知"""
    pack_occurrence: int = 0
    """同一交易和礼物 ID 在包内的序号"""

    @classmethod
    def from_command(cls, data: dict):
        medal_info = data.get('medal_info', None)
        if medal_info is not None:
            medal_level = medal_info['medal_level']
            medal_name = medal_info['medal_name']
            medal_room_id = medal_info['anchor_roomid']
            medal_ruid = medal_info['target_id']
        else:
            medal_level = 0
            medal_name = ''
            medal_room_id = 0
            medal_ruid = 0

        def _to_int(v, default=0) -> int:
            try:
                return int(v)
            except (TypeError, ValueError, OverflowError):
                return default

        price = _to_int(data.get('price'), 0)
        num = _to_int(data.get('num'), 0)
        total_coin = _to_int(data.get('total_coin'), 0)

        blind_gift = data.get('blind_gift') or (data.get('batch_combo_send') or {}).get('blind_gift')
        is_blind_box = bool(blind_gift)

        if is_blind_box:
            gift_tip_price = _to_int((blind_gift or {}).get('gift_tip_price'), 0)
            unit_price = gift_tip_price or price

            total_price = unit_price * num if (unit_price > 0 and num > 0) else total_coin
        else:
            total_price = total_coin

        return cls(
            gift_name=data['giftName'],
            num=data['num'],
            uname=data['uname'],
            face=data['face'],
            guard_level=data['guard_level'],
            uid=data['uid'],
            timestamp=data['timestamp'],
            gift_id=data['giftId'],
            gift_type=data['giftType'],
            gift_img_basic=data['gift_info']['img_basic'],
            action=data['action'],
            price=data['price'],
            rnd=data.get('rnd', ''),
            coin_type=data['coin_type'],
            total_coin=data['total_coin'],
            total_price=total_price,
            tid=data.get('tid', ''),
            medal_level=medal_level,
            medal_name=medal_name,
            medal_room_id=medal_room_id,
            medal_ruid=medal_ruid,
            is_blind_box=is_blind_box,
            blind_cost_coin=total_coin if is_blind_box and total_coin > 0 else None,
        )


class SendGiftV2Command(TypedDict):
    pb: str


class SendGiftV2DecodeError(ValueError):
    pass


@dataclasses.dataclass(frozen=True, slots=True)
class MedalInfo(pb_msg.BaseMessage):
    anchor_uid: Annotated[int, pb_anno.Field(1)] = 0
    medal_level: Annotated[int, pb_anno.Field(5)] = 0
    medal_name: Annotated[str, pb_anno.Field(6)] = ''
    guard_level: Annotated[int, pb_anno.Field(11)] = 0


@dataclasses.dataclass(frozen=True, slots=True)
class BlindGift(pb_msg.BaseMessage):
    gift_action: Annotated[int, pb_anno.Field(1)] = 0
    original_gift_id: Annotated[int, pb_anno.Field(2)] = 0
    original_gift_name: Annotated[str, pb_anno.Field(3)] = ''
    action: Annotated[str, pb_anno.Field(5)] = ''
    blind_price: Annotated[int, pb_anno.Field(6)] = 0


@dataclasses.dataclass(frozen=True, slots=True)
class GiftEffect(pb_msg.BaseMessage):
    img_basic: Annotated[str, pb_anno.Field(1)] = ''


@dataclasses.dataclass(frozen=True, slots=True)
class GiftData(pb_msg.BaseMessage):
    gift_id: Annotated[int, pb_anno.Field(1)] = 0
    gift_name: Annotated[str, pb_anno.Field(2)] = ''
    num: Annotated[int, pb_anno.Field(3)] = 0
    gift_type: Annotated[int, pb_anno.Field(4)] = 0
    price: Annotated[int, pb_anno.Field(5)] = 0
    total_coin: Annotated[int, pb_anno.Field(6)] = 0
    discount_price: Annotated[int, pb_anno.Field(7)] = 0
    coin_type: Annotated[str, pb_anno.Field(8)] = ''
    tid: Annotated[str, pb_anno.Field(9)] = ''
    timestamp: Annotated[int, pb_anno.Field(10)] = 0
    rnd: Annotated[str, pb_anno.Field(12)] = ''
    action: Annotated[str, pb_anno.Field(18)] = ''
    effect: Annotated[GiftEffect, pb_anno.Field(35)] = dataclasses.field(
        default_factory=GiftEffect
    )


@dataclasses.dataclass(frozen=True, slots=True)
class SendGiftV2(pb_msg.BaseMessage):
    uid: Annotated[int, pb_anno.Field(1)] = 0
    uname: Annotated[str, pb_anno.Field(2)] = ''
    face: Annotated[str, pb_anno.Field(3)] = ''
    medal: Annotated[MedalInfo, pb_anno.Field(8)] = dataclasses.field(
        default_factory=MedalInfo
    )
    blind: Annotated[BlindGift, pb_anno.Field(9)] = dataclasses.field(
        default_factory=BlindGift
    )
    gift: Annotated[list[GiftData], pb_anno.Field(10)] = dataclasses.field(
        default_factory=list
    )


class SendGiftV2Message:
    @classmethod
    def from_command(cls, data: SendGiftV2Command) -> tuple[GiftMessage, ...]:
        try:
            proto = SendGiftV2.loads(base64.b64decode(data['pb'], validate=True))
        except (binascii.Error, EOFError, KeyError, TypeError, ValueError) as exc:
            raise SendGiftV2DecodeError from exc

        if not proto.gift:
            raise SendGiftV2DecodeError

        blind = proto.blind
        is_blind_box = bool(blind.original_gift_id or blind.original_gift_name)
        messages: list[GiftMessage] = []
        occurrences: dict[tuple, int] = {}
        for gift in proto.gift:
            if gift.gift_id <= 0 or gift.num <= 0 or not gift.gift_name:
                raise SendGiftV2DecodeError
            total_price = gift.price * gift.num if is_blind_box or (gift.num != 1 and gift.total_coin > 0) else gift.total_coin
            total_coin = gift.total_coin if is_blind_box else total_price
            blind_cost_coin = None
            if is_blind_box:
                if blind.blind_price > 0:
                    blind_cost_coin = blind.blind_price * gift.num
                else:
                    blind_cost_coin = gift.total_coin if gift.total_coin > 0 else None
                    logger.warning(
                        'SEND_GIFT_V2 blind-box price missing; legacy cost fallback gift_id=%d',
                        gift.gift_id,
                    )
            identity = (gift.tid, gift.gift_id)
            occurrence = occurrences.get(identity, 0)
            occurrences[identity] = occurrence + 1
            messages.append(
                GiftMessage(
                    gift_name=gift.gift_name,
                    num=gift.num,
                    uname=proto.uname,
                    face=proto.face,
                    guard_level=proto.medal.guard_level,
                    uid=proto.uid,
                    timestamp=gift.timestamp,
                    gift_id=gift.gift_id,
                    gift_type=gift.gift_type,
                    gift_img_basic=gift.effect.img_basic,
                    action=gift.action,
                    price=gift.price,
                    rnd=gift.rnd,
                    coin_type=gift.coin_type,
                    total_coin=total_coin,
                    total_price=total_price,
                    tid=gift.tid,
                    medal_level=proto.medal.medal_level,
                    medal_name=proto.medal.medal_name,
                    medal_ruid=proto.medal.anchor_uid,
                    is_blind_box=is_blind_box,
                    blind_cost_coin=blind_cost_coin,
                    pack_occurrence=occurrence,
                )
            )
        return tuple(messages)


@dataclasses.dataclass
class CommonNoticeDanmakuSegment:
    segment_type: int = 0
    """分段类型"""
    font_color: str = ''
    """字体颜色"""
    text: str = ''
    """文本内容"""

    @classmethod
    def from_command(cls, data: dict):
        return cls(
            segment_type=data.get('type', 0),
            font_color=data.get('font_color', ''),
            text=data.get('text', ''),
        )


@dataclasses.dataclass
class CommonNoticeDanmakuMessage:
    """
    通知类弹幕消息（COMMON_NOTICE_DANMAKU）
    """

    terminals: List[int] = dataclasses.field(default_factory=list)
    """终端类型"""
    content_segments: List[CommonNoticeDanmakuSegment] = dataclasses.field(default_factory=list)
    """分段文本"""

    order_id: str = ''

    @classmethod
    def from_command(cls, data: dict):
        segments = [
            CommonNoticeDanmakuSegment.from_command(segment)
            for segment in data.get('content_segments', [])
        ]
        return cls(
            terminals=data.get('terminals', []),
            content_segments=segments,
            order_id=data.get('order_id', ''),
        )

    @property
    def content_text(self) -> str:
        return ''.join(segment.text for segment in self.content_segments if segment.text)


@dataclasses.dataclass
class GuardBuyMessage:
    """
    上舰消息
    """

    uid: int = 0
    """用户ID"""
    username: str = ''
    """用户名"""
    guard_level: int = 0
    """舰队等级，0非舰队，1总督，2提督，3舰长"""
    num: int = 0  # 可以理解为礼物数量？
    """数量"""
    price: int = 0
    """单价金瓜子数"""
    gift_id: int = 0
    """礼物ID"""
    gift_name: str = ''
    """礼物名"""
    start_time: int = 0
    """开始时间戳，和结束时间戳相同"""
    end_time: int = 0
    """结束时间戳，和开始时间戳相同"""

    @classmethod
    def from_command(cls, data: dict):
        return cls(
            uid=data['uid'],
            username=data['username'],
            guard_level=data['guard_level'],
            num=data['num'],
            price=data['price'],
            gift_id=data['gift_id'],
            gift_name=data['gift_name'],
            start_time=data['start_time'],
            end_time=data['end_time'],
        )


@dataclasses.dataclass
class UserToastV2Message:
    """
    另一个上舰消息，包含的数据更多
    """

    uid: int = 0
    """用户ID"""
    username: str = ''
    """用户名"""
    guard_level: int = 0
    """舰队等级，0非舰队，1总督，2提督，3舰长"""
    num: int = 0  # 可以理解为礼物数量？
    """数量"""
    price: int = 0
    """原始 pay_info.price（金瓜子），保留 WS 金额口径"""
    unit: str = ''
    """单位，根据开放平台的文档，正常单位为“月”，如为其他内容，无视`guard_num`以本字段内容为准，例如`*3天`"""
    gift_id: int = 0
    """礼物ID"""
    start_time: int = 0
    """开始时间戳，和结束时间戳相同"""
    end_time: int = 0
    """结束时间戳，和开始时间戳相同"""
    source: int = 0
    """猜测0是付费买的，2是赠送的。现在上舰时会先发一条0的消息再发一条2的消息，官方的评论栏不会显示2的消息"""
    toast_msg: str = ''
    """提示信息（"<%XXX%> 在主播XXX的直播间开通了舰长，今天是TA陪伴主播的第XXX天"）"""

    payflow_id: str = ''
    lot_id: int = 0

    @classmethod
    def from_command(cls, data: dict):
        sender_info = data['sender_uinfo']
        guard_info = data['guard_info']
        pay_info = data['pay_info']
        gift_info = data['gift_info']
        option = data['option']
        return cls(
            uid=sender_info['uid'],
            username=sender_info['base']['name'],
            guard_level=guard_info['guard_level'],
            num=pay_info['num'],
            price=pay_info['price'],
            unit=pay_info['unit'],
            gift_id=gift_info['gift_id'],
            start_time=guard_info['start_time'],
            end_time=guard_info['end_time'],
            source=option['source'],
            toast_msg=data['toast_msg'],
            payflow_id=pay_info.get('payflow_id') or data.get('payflow_id', ''),
            lot_id=option.get('lot_id') or data.get('lot_id', 0),
        )


@dataclasses.dataclass
class SuperChatMessage:
    """
    醒目留言消息
    """

    price: int = 0
    """价格（人民币）"""
    message: str = ''
    """消息"""
    message_trans: str = ''
    """消息日文翻译"""
    start_time: int = 0
    """开始时间戳"""
    end_time: int = 0
    """结束时间戳"""
    time: int = 0
    """剩余时间（约等于 结束时间戳 - 开始时间戳）"""
    id: int = 0
    """醒目留言ID，删除时用"""
    gift_id: int = 0
    """礼物ID"""
    gift_name: str = ''
    """礼物名"""
    uid: int = 0
    """用户ID"""
    uname: str = ''
    """用户名"""
    face: str = ''
    """用户头像URL"""
    guard_level: int = 0
    """舰队等级，0非舰队，1总督，2提督，3舰长"""
    user_level: int = 0
    """用户等级"""
    background_bottom_color: str = ''
    """底部背景色，'#rrggbb'"""
    background_color: str = ''
    """背景色，'#rrggbb'"""
    background_icon: str = ''
    """背景图标"""
    background_image: str = ''
    """背景图URL"""
    background_price_color: str = ''
    """背景价格颜色，'#rrggbb'"""
    medal_level: int = 0
    """勋章等级"""
    medal_name: str = ''
    """勋章名"""
    medal_room_id: int = 0
    """勋章房间ID"""
    medal_ruid: int = 0
    """勋章主播ID"""

    @classmethod
    def from_command(cls, data: dict):
        medal_info = data.get('medal_info', None)
        if medal_info is not None:
            medal_level = medal_info['medal_level']
            medal_name = medal_info['medal_name']
            medal_room_id = medal_info['anchor_roomid']
            medal_ruid = medal_info['target_id']
        else:
            medal_level = 0
            medal_name = ''
            medal_room_id = 0
            medal_ruid = 0

        return cls(
            price=data['price'],
            message=data['message'],
            message_trans=data['message_trans'],
            start_time=data['start_time'],
            end_time=data['end_time'],
            time=data['time'],
            id=data['id'],
            gift_id=data['gift']['gift_id'],
            gift_name=data['gift']['gift_name'],
            uid=data['uid'],
            uname=data['user_info']['uname'],
            face=data['user_info']['face'],
            guard_level=data['user_info']['guard_level'],
            user_level=data['user_info']['user_level'],
            background_bottom_color=data['background_bottom_color'],
            background_color=data['background_color'],
            background_icon=data['background_icon'],
            background_image=data['background_image'],
            background_price_color=data['background_price_color'],
            medal_level=medal_level,
            medal_name=medal_name,
            medal_room_id=medal_room_id,
            medal_ruid=medal_ruid,
        )


@dataclasses.dataclass
class SuperChatDeleteMessage:
    """
    删除醒目留言消息
    """

    ids: List[int] = dataclasses.field(default_factory=list)
    """醒目留言ID数组"""

    @classmethod
    def from_command(cls, data: dict):
        return cls(
            ids=data['ids'],
        )


@dataclasses.dataclass
class InteractWordMessage:
    """
    进入房间、关注主播等互动消息（旧版）
    """

    uid: int = 0
    """用户ID"""
    uname: str = ''
    """用户名"""
    face: str = ''
    """用户头像URL"""
    timestamp: int = 0
    """时间戳"""
    msg_type: int = 0
    """互动类型"""

    @classmethod
    def from_command(cls, data: dict):
        uinfo = data.get('uinfo') or {}
        base = uinfo.get('base') or {}
        return cls(
            uid=data.get('uid', 0),
            uname=data.get('uname') or data.get('username', ''),
            face=base.get('face', '') or data.get('face', ''),
            timestamp=data.get('timestamp', 0),
            msg_type=data.get('msg_type', 0),
        )


@dataclasses.dataclass
class InteractWordV2Message:
    """
    进入房间、关注主播等互动消息
    """

    uid: int = 0
    """用户ID"""
    username: str = ''
    """用户名"""
    face: str = ''
    """用户头像URL"""
    timestamp: int = 0
    """时间戳"""
    msg_type: int = 0
    """`{1: '进入', 2: '关注了', 3: '分享了', 4: '特别关注了', 5: '互粉了', 6: '为主播点赞了'}`"""

    @classmethod
    def from_command(cls, data: dict):
        try:
            proto = pb.InteractWordV2.loads(base64.b64decode(data['pb']))
        except Exception as exc:
            logger.exception("[InteractWordV2] decode failed error_type=%s", type(exc).__name__, exc_info=False)
            return cls(
                uid=data.get('uid', 0),
                username=data.get('uname') or data.get('username', ''),
                face=data.get('face', ''),
                timestamp=data.get('timestamp', 0),
                msg_type=data.get('msg_type', 0),
            )
        return cls(
            uid=proto.uid,
            username=proto.uname,
            face=proto.uinfo.base.face,
            timestamp=proto.timestamp,
            msg_type=proto.msg_type,
        )
