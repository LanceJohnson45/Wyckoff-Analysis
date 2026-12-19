/** 威科夫常见触发信号的白话解读，供筛选看板与触发归因页辅助学习理解。 */
export interface TriggerGuide {
  title: string
  plain: string
  watch: string
}

const GUIDE_BY_KEY: Record<string, TriggerGuide> = {
  evr: {
    title: 'Effort vs Result（放量不跌）',
    plain: '成交量明显放大（努力大），但股价没有大跌甚至收出下影线/阳线（结果小），说明有人在低位大笔承接抛压、主力在悄悄吸筹。',
    watch: '重点看次日能否缩量站稳、不跌破当天低点（支撑位）；若次日放量反包或突破区间上沿，吸筹确认度更高。',
  },
  spring: {
    title: 'Spring（终极震仓）',
    plain: '股价先假跌破箱体下沿/关键支撑位，把恐慌盘和止损盘洗出去，随后迅速拉回支撑位上方收盘，属于威科夫经典的“挖坑洗盘”买点。',
    watch: '最怕再次有效跌破挖坑低点；如果随后出现缩量回踩测试（Test）不创新低，往往是高盈亏比启动点。',
  },
  lps: {
    title: 'LPS（缩量回踩 / 最后支撑点）',
    plain: '股价突破或走强后，缩量回踩关键支撑或均线，抛压衰竭、卖盘枯竭，是趋势启动前的低风险上车点。',
    watch: '观察回踩时成交量是否明显小于上涨日，且收盘守住支撑线；放量跌穿则回踩失败。',
  },
  sos: {
    title: 'SOS（强势信号 / 量价点火）',
    plain: '带量长阳突破震荡区上沿或阻力位，说明买方彻底压倒卖方，筹码收集结束、准备进入拉升段。',
    watch: '不要盲目在乖离过大时追高，优先等突破后的小幅缩量回踩（LPS）再介入。',
  },
  compression: {
    title: 'Compression（压缩蓄势）',
    plain: '股价波动幅度越收越窄、成交量持续萎缩（地量蓄势），像弹簧被压紧，通常意味着变盘方向临近。',
    watch: '等待放量向上突破箱体上沿确认方向，向下破位则放弃。',
  },
  trend_pb: {
    title: 'TrendPB（趋势回踩）',
    plain: '股票处于多头主升通道中，借大盘或短线获利盘回吐缩量回踩 MA20/前期平台支撑，属于顺势低吸结构。',
    watch: '关注 MA20 乖离与支撑位防守，跌破趋势支撑及时止损。',
  },
}

export function describeTrigger(rawOrLabel: string): TriggerGuide | null {
  const s = rawOrLabel.toLowerCase()
  if (s.includes('evr') || s.includes('effort') || s.includes('放量不跌')) return GUIDE_BY_KEY.evr!
  if (s.includes('spring') || s.includes('震仓')) return GUIDE_BY_KEY.spring!
  if (s.includes('lps') || s.includes('缩量回踩')) return GUIDE_BY_KEY.lps!
  if (s.includes('sos') || s.includes('点火') || s.includes('强势')) return GUIDE_BY_KEY.sos!
  if (s.includes('compression') || s.includes('压缩')) return GUIDE_BY_KEY.compression!
  if (s.includes('trend') || s.includes('趋势回踩')) return GUIDE_BY_KEY.trend_pb!
  return null
}
