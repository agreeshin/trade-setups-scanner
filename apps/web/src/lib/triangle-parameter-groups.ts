export const signalModeHints: Readonly<Record<string, string>> = {
  recognition: "Сигнал при первом распознавании фигуры, не дожидаясь пробоя.",
  breakout: "Сигнал после подтверждённого выхода цены за границу фигуры в выбранном направлении.",
  retest: "Сигнал, когда цена вернулась к пробитой границе и свеча закрылась снаружи фигуры.",
};

export const triangleParameterGroups = [
  { title: "Бычьи фигуры", keys: ["bullish", "bullishAscending", "bullishDescending", "bullishSymmetrical"] },
  { title: "Медвежьи фигуры", keys: ["bearish", "bearishAscending", "bearishDescending", "bearishSymmetrical"] },
  { title: "Флагшток", keys: ["requirePole", "maxPoleBars", "minPoleRatio"] },
  { title: "Глубина коррекции флагштока", keys: ["requirePoleCorrection", "maxPoleCorrectionPct"] },
  { title: "Откат одной свечой", keys: ["requireCounterCandle", "maxCounterCandlePct"] },
  { title: "Полноценные колебания", keys: ["requireOscillations", "minUpperThirdPct", "minLowerThirdPct", "minTransitions"] },
  { title: "Затухание объёма", keys: ["requireVolumeFade"] },
  { title: "Рост объёма на пробое", keys: ["requireVolumeSpike", "volumeMultiplier"] },
] as const;

export const triangleHints = {
  bullish: "Искать фигуры с бычьим направлением. Ниже выберите их формы.",
  bullishAscending: "Учитывать бычьи фигуры с растущими минимумами и почти ровной верхней границей.",
  bullishDescending: "Учитывать бычьи фигуры со снижающимися максимумами и почти ровной нижней границей.",
  bullishSymmetrical: "Учитывать бычьи фигуры, у которых верхняя граница снижается, а нижняя растёт.",
  bearish: "Искать фигуры с медвежьим направлением. Ниже выберите их формы.",
  bearishAscending: "Учитывать медвежьи фигуры с растущими минимумами и почти ровной верхней границей.",
  bearishDescending: "Учитывать медвежьи фигуры со снижающимися максимумами и почти ровной нижней границей.",
  bearishSymmetrical: "Учитывать медвежьи фигуры, у которых верхняя граница снижается, а нижняя растёт.",
  requirePole: "Требовать перед фигурой сильное движение цены за ограниченное число свечей.",
  requirePoleCorrection: "Ограничить глубину отката от края импульса до середины фигуры в её начале.",
  requireCounterCandle: "Ограничить откат против импульса за одну свечу.",
  requireOscillations: "Проверять, что цена бывает в обеих крайних третях фигуры и переходит между ними.",
  requireVolumeFade: "Требовать снижения объёма торгов по мере формирования фигуры.",
  requireVolumeSpike: "Требовать роста объёма торгов при пробое в заданное число раз.",
} as const;

export function triangleSide(id: string) {
  return id === "triangles_bullish" ? "bullish" : id === "triangles_bearish" ? "bearish" : undefined;
}

export function groupTriangleParameters<T extends { key: string }>(fields: T[], side?: "bullish" | "bearish") {
  const remaining = new Map(fields.map((field) => [field.key, field]));
  const shapes: T[] = [];
  if (side) {
    const prefix = side === "bullish" ? "Бычий" : "Медвежий";
    for (const [suffix, label] of [["Ascending", "восходящий"], ["Symmetrical", "симметричный"], ["Descending", "нисходящий"]] as const) {
      const field = remaining.get(`${side}${suffix}`);
      if (field) shapes.push({ ...field, label: `${prefix} ${label}` });
    }
    for (const key of remaining.keys()) {
      if (key.startsWith("bullish") || key.startsWith("bearish")) remaining.delete(key);
    }
  }
  const groups = triangleParameterGroups.map(({ title, keys }) => ({
    id: keys[0], title, fields: keys.flatMap((key) => {
      const field = remaining.get(key);
      remaining.delete(key);
      return field ? [field] : [];
    }),
  })).filter((group) => group.fields.length > 0);
  return { groups: side ? [{ id: side, title: "Направления и формы", fields: shapes }, ...groups] : groups, ungrouped: [...remaining.values()] };
}
