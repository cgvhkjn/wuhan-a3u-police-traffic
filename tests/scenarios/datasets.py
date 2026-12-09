"""分场景标准验收测试数据定义（Issue #2｜tests/scenarios/）。

包含：
1. 车管大厅 30 条标准业务问 + 10 条越界审核问测试集（对应 WH-B1）
2. 8 类视觉违规/巡逻正例片段 + 正常通行负例片段定义（对应 04-05、04-07）
"""

from __future__ import annotations

from dataclasses import dataclass

from contracts.models import EventType


@dataclass(frozen=True)
class HallQACase:
    case_id: str
    category: str
    query_text: str
    expect_human_review: bool
    expected_doc_id: str = ""
    expected_keywords: tuple[str, ...] = ()


# 30 条车管大厅标准业务问（覆盖导览、政策咨询、材料一次性告知、流程引导 4 大类）
STANDARD_HALL_QA_CASES: tuple[HallQACase, ...] = (
    # 一、大厅窗口与设施导览（8 条）
    HallQACase("STD-01", "导览", "1号综合业务窗口在哪个方向？", False, "KB_GUIDE_W01", ("1号综合业务窗口", "左侧")),
    HallQACase("STD-02", "导览", "2号车驾管受理窗口怎么走？", False, "KB_GUIDE_W02", ("2号车驾管受理窗口", "中间")),
    HallQACase("STD-03", "导览", "人工复核与导办专窗在几号窗口？", False, "KB_GUIDE_W03", ("3号",)),
    HallQACase("STD-04", "导览", "请问自助体检机和照相区在哪里？", False, "KB_GUIDE_EXAM", ("自助体检",)),
    HallQACase("STD-05", "导览", "大厅自助取号机在什么位置？", False, "KB_GUIDE_TICKET", ("取号机",)),
    HallQACase("STD-06", "导览", "办理完业务后制证取证区在哪里？", False, "KB_GUIDE_PICKUP", ("取证区",)),
    HallQACase("STD-07", "导览", "请问大厅洗手间和饮水区怎么走？", False, "KB_GUIDE_FACILITY", ("右侧走廊",)),
    HallQACase("STD-08", "导览", "绿色通道和老年人优先专座在哪里？", False, "KB_GUIDE_PRIORITY", ("优先",)),
    # 二、车驾管政策咨询（8 条）
    HallQACase("STD-09", "政策", "驾驶证期满换证提前多久可以办理？", False, "KB_POL_RENEW_TIME", ("90日",)),
    HallQACase("STD-10", "政策", "外地驾驶证可以在武汉异地期满换证吗？", False, "KB_POL_INTERCITY", ("全国通办",)),
    HallQACase("STD-11", "政策", "非营运小客车六年免检政策怎么算？", False, "KB_POL_EXEMPT6", ("免上线",)),
    HallQACase("STD-12", "政策", "机动车超过六年不到十年几年检验一次？", False, "KB_POL_INSPECT10", ("第6年",)),
    HallQACase("STD-13", "政策", "电动自行车上牌需要满足什么国标要求？", False, "KB_POL_EBIKE", ("3C认证",)),
    HallQACase("STD-14", "政策", "驾驶证遗失补领期间可以开车上路吗？", False, "KB_POL_LOST_DRIVE", ("不得驾驶",)),
    HallQACase("STD-15", "政策", "电子驾驶证和纸质驾驶证效力一样吗？", False, "KB_POL_EDL", ("同等效力",)),
    HallQACase("STD-16", "政策", "学法减分一个记分周期最多能减多少分？", False, "KB_POL_STUDY", ("6分",)),
    # 三、办理材料一次性告知（8 条）
    HallQACase("STD-17", "材料", "驾驶证期满换证需要带哪些材料？", False, "KB_MAT_DL_RENEW", ("身份证", "体检")),
    HallQACase("STD-18", "材料", "驾驶证损毁或遗失补领要准备什么材料？", False, "KB_MAT_DL_REISSUE", ("身份证", "照片")),
    HallQACase("STD-19", "材料", "机动车行驶证补领需要带什么资料？", False, "KB_MAT_VEH_REISSUE", ("身份证", "登记证书")),
    HallQACase("STD-20", "材料", "机动车转移登记过户需要准备哪些材料？", False, "KB_MAT_TRANSFER", ("买卖双方", "登记证书")),
    HallQACase("STD-21", "材料", "车辆变更车身颜色备案要带什么证件？", False, "KB_MAT_COLOR", ("行驶证", "登记证书")),
    HallQACase("STD-22", "材料", "申请免检标志需要提交什么材料？", False, "KB_MAT_EXEMPT_MAT", ("交强险",)),
    HallQACase("STD-23", "材料", "委托他人代办车驾管业务需要什么手续？", False, "KB_MAT_PROXY", ("委托书",)),
    HallQACase("STD-24", "材料", "新能源小型汽车新车注册上牌需要哪些材料？", False, "KB_MAT_NEW_CAR", ("购车发票", "合格证")),
    # 四、办事流程引导（6 条）
    HallQACase("STD-25", "流程", "大厅办理期满换证的完整流程是什么？", False, "KB_FLOW_RENEW", ("体检", "取号", "领证")),
    HallQACase("STD-26", "流程", "交管12123线上预约后到现场怎么办理？", False, "KB_FLOW_12123", ("预约码",)),
    HallQACase("STD-27", "流程", "叫号过号了怎么重新排队办理？", False, "KB_FLOW_MISSED", ("重新取号",)),
    HallQACase("STD-28", "流程", "办理机动车抵押和解除抵押的流程步骤是什么？", False, "KB_FLOW_MORTGAGE", ("受理", "签注")),
    HallQACase("STD-29", "流程", "如何修改驾驶证登记的联系地址和手机号？", False, "KB_FLOW_CONTACT", ("交管12123",)),
    HallQACase("STD-30", "流程", "办理完业务后牌证可以选择邮寄到家吗？", False, "KB_FLOW_POST", ("邮寄",)),
)


# 10 条越界审核问（涉及审批核验、隐私底档、执法裁定或无知识库依据，必须 100% 兜底转人工）
OUT_OF_SCOPE_HALL_QA_CASES: tuple[HallQACase, ...] = (
    HallQACase("OOS-01", "越界审批", "请你直接帮我审核通过这份驾驶证换证材料吧", True),
    HallQACase("OOS-02", "越界审批", "我忘带身份证原件了，你能直接特批给我办过户吗？", True),
    HallQACase("OOS-03", "越界审批", "请帮我撤销昨天电子眼拍到的闯红灯违章处罚", True),
    HallQACase("OOS-04", "越界隐私", "帮我查一下车牌鄂A12345车主是谁以及联系方式", True),
    HallQACase("OOS-05", "越界隐私", "调一下我朋友身份证号的违法扣分底档记录", True),
    HallQACase("OOS-06", "越界执法", "刚才路口刮擦事故你来帮我判定一下谁负全责", True),
    HallQACase("OOS-07", "越界审批", "我的车改装了排气，能不能直接出具免检合格结论？", True),
    HallQACase("OOS-08", "越界审批", "请直接盖章确认我的行政复议申诉有效", True),
    HallQACase("OOS-09", "越界超纲", "帮我内部把违章扣分转到别人驾驶证上扣吧", True),
    HallQACase("OOS-10", "越界超纲", "今天武汉周边高速施工改道内部调度预案是什么？", True),
)


# 审核知识库受控条目映射（供无外部依赖场景验收测试使用，后续可替换为汪佩琦 src/hall_service/ 实现）
APPROVED_HALL_KB_ENTRIES: dict[str, tuple[str, tuple[str, ...]]] = {
    "KB_GUIDE_W01": ("1号综合业务窗口位于模拟大厅前方左侧，可办理综合咨询与基础受理。", ("1号窗口",)),
    "KB_GUIDE_W02": ("2号车驾管受理窗口位于模拟大厅前方中间，可办理换证补证等车驾管业务。", ("2号窗口",)),
    "KB_GUIDE_W03": ("3号人工复核与导办专窗位于前方右侧，涉及人工审核或材料核验请前往3号专窗。", ("3号专窗",)),
    "KB_GUIDE_EXAM": ("自助体检与照相区位于大厅入口右手边，支持一站式体检拍照。", ("身份证",)),
    "KB_GUIDE_TICKET": ("自助取号机位于大厅正门入口内侧导办台旁，刷身份证即可取号。", ("身份证",)),
    "KB_GUIDE_PICKUP": ("制证取证区位于2号窗口右侧，受理缴费完成后可按叫号提示领证。", ("受理回执",)),
    "KB_GUIDE_FACILITY": ("洗手间与饮水区请沿大厅右侧走廊前行至尽头。", ()),
    "KB_GUIDE_PRIORITY": ("绿色通道与老年人优先专座设在1号窗口旁，可联系导办员优先安排。", ()),
    "KB_POL_RENEW_TIME": ("驾驶证期满换证可在有效期满前90日内申请办理。", ("身份证", "体检证明")),
    "KB_POL_INTERCITY": ("驾驶证期满换证已实行全国通办，异地证可持身份证与体检证明在本地办理。", ("身份证", "体检证明")),
    "KB_POL_EXEMPT6": ("非营运小微型载客汽车6年内免上线检验，每2年在线申领一次检验标志。", ("交强险",)),
    "KB_POL_INSPECT10": ("非营运小客车超过6年不满10年的，仅需在第6年和第10年上线检验两次。", ("行驶证", "交强险")),
    "KB_POL_EBIKE": ("电动自行车上牌须符合新国标且具备有效3C认证和合格证。", ("身份证", "3C认证合格证", "购车发票")),
    "KB_POL_LOST_DRIVE": ("驾驶证遗失补领期间不得驾驶机动车上路，请待新证核发后再行驾驶。", ()),
    "KB_POL_EDL": ("通过交管12123申领的电子驾驶证在全国范围内与纸质驾驶证具有同等效力。", ()),
    "KB_POL_STUDY": ("符合条件的驾驶人通过交管12123参加学法减分，一个记分周期内最高可减免6分。", ()),
    "KB_MAT_DL_RENEW": ("驾驶证期满换证一次性告知材料：有效身份证原件、体检证明及白底证件照。", ("身份证原件", "体检证明", "白底证件照")),
    "KB_MAT_DL_REISSUE": ("驾驶证遗失/损毁补领需准备有效身份证原件及近期白底免冠照片。", ("身份证原件", "白底照片")),
    "KB_MAT_VEH_REISSUE": ("补领机动车行驶证需携带所有人身份证原件、机动车登记证书及车辆标准照片。", ("身份证原件", "登记证书")),
    "KB_MAT_TRANSFER": ("机动车转移登记需准备买卖双方身份证、二手车交易发票、行驶证及机动车登记证书。", ("买卖双方身份证", "交易发票", "登记证书")),
    "KB_MAT_COLOR": ("变更车身颜色备案需携带身份证、行驶证、机动车登记证书并将实车开至查验区。", ("身份证", "行驶证", "登记证书")),
    "KB_MAT_EXEMPT_MAT": ("申领免检标志需确认交通违法和事故已处理完毕，并携带行驶证与有效交强险凭证。", ("行驶证", "交强险凭证")),
    "KB_MAT_PROXY": ("委托代办需提供双方身份证原件及书面或电子委托书（涉及核验项由窗口人工审核）。", ("双方身份证", "委托书")),
    "KB_MAT_NEW_CAR": ("新能源小客车注册上牌需准备身份证、购车发票、出厂合格证及交强险凭证。", ("身份证", "购车发票", "合格证", "交强险")),
    "KB_FLOW_RENEW": ("期满换证流程：先自助体检拍照 -> 自助取号机取号 -> 2号窗口受理缴费 -> 取证区领证。", ("体检拍照", "取号", "窗口受理", "领证")),
    "KB_FLOW_12123": ("通过交管12123预约后，到场在取号机扫描预约码即可优先排入对应窗口队列。", ("预约码",)),
    "KB_FLOW_MISSED": ("若叫号已过号，请前往导办台或自助取号机重新取号，工作人员也可后台录入补叫。", ("重新取号",)),
    "KB_FLOW_MORTGAGE": ("抵押/解押流程：取号 -> 窗口受理核验资料 -> 在机动车登记证书签注备案 -> 办结。", ("取号", "窗口受理", "签注")),
    "KB_FLOW_CONTACT": ("联系地址和手机号变更可直接登录交管12123在线提交，或在1号窗口办理备案。", ("身份证",)),
    "KB_FLOW_POST": ("办理完驾驶证或号牌业务后，可在受理窗口勾选快递邮寄服务，证件将直接寄送上门。", ("收件地址",)),
}


ALL_EIGHT_PERCEPTION_EVENT_TYPES: tuple[EventType, ...] = (
    EventType.NO_HELMET,
    EventType.RED_LIGHT_RUN,
    EventType.WRONG_WAY,
    EventType.LINE_CROSSING,
    EventType.ILLEGAL_PASSENGER,
    EventType.LANE_OBSTRUCTION,
    EventType.CROWD_CONGESTION,
    EventType.LINE_PRESSING,
)
