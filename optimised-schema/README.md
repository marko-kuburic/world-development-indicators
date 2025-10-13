# MongoDB Queries - Optimized Schema (High Performance)

Ovaj folder sadrži **optimizovane MongoDB upite** za analizu World Development Indicators podataka koji koriste napredne tehnike optimizacije. Svi upiti koriste **compound indekse** i postižu dramatičko poboljšanje performansi u odnosu na neoptimizovane verzije.

## Ključne optimizacije

- **Compound Index:** `{indicator_code: 1, year: 1, country_code: 1}`
- **Early Filtering:** $match na vrhu pipeline-a
- **Index-Friendly Queries:** Minimizovano pretraživanje dokumenata
- **Rezultat:** **52x-914x speedup** sa **99.4-99.9% smanjenjem vremena**

## 📊 Performance Statistike

### Vreme izvršavanja upita
![Time Statistics](time_statistics_IN_25_2021.png)

### Broj dokumenata koji učestvuju u upitima
![Document Statistics](document_statistics_IN_25_2021.png)

Grafikoni prikazuju dramatično poboljšanje performansi optimizovanih upita (v2) u odnosu na neoptimizovane (v1). Optimizovani upiti koriste indekse i obrađuju daleko manji broj dokumenata, što rezultuje značajno kraćim vremenom izvršavanja.

---

## Upit 1: Prosečan GDP po glavi stanovnika po grupama prihoda

**Pitanje:** Koji su top 3 zemlje po prosečnom GDP per capita u svakoj grupi prihoda (income group) za period 2000-2018?

**Kod upita:**
```javascript
db.getCollection("indicators").aggregate([
  { 
    $match: { 
      indicator_code: "NY.GDP.PCAP.CD", 
      year: { 
        $gte: 2000, 
        $lte: 2018 
      } 
    } 
  },
  { 
    $group: { 
      _id: { 
        country_code: "$country_code", 
        country_name: "$country_name" 
      }, 
      avg_gdp_per_capita: { $avg: "$value" } 
    } 
  },
  { 
    $lookup: { 
      from: "countries", 
      localField: "_id.country_code", 
      foreignField: "country_code", 
      as: "country_info" 
    } 
  },
  { $unwind: "$country_info" },
  { 
    $match: { 
      "country_info.income_group": { $not: { $type: "double" } } 
    } 
  },
  { 
    $group: { 
      _id: "$country_info.income_group", 
      countries: { 
        $push: { 
          country_name: "$_id.country_name", 
          avg_gdp_per_capita: "$avg_gdp_per_capita" 
        } 
      } 
    } 
  },
  { $unwind: "$countries" },
  { 
    $sort: { 
      "_id": 1, 
      "countries.avg_gdp_per_capita": -1 
    } 
  },
  { 
    $group: { 
      _id: "$_id", 
      countries: { $push: "$countries" } 
    } 
  },
  { 
    $project: { 
      income_group: "$_id", 
      top_countries: { $slice: ["$countries", 3] }, 
      _id: 0 
    } 
  },
  { $sort: { income_group: 1 } }
])
```

**Optimizacija:** ✅ Early $match sa indicator_code i year range koristi compound index  
**Rezultat izvršavanja:** Top 3 zemlje po grupama prihoda - High income: Monaco, Liechtenstein, Luxembourg; Upper middle income: Qatar, Kuwait, UAE; itd.

**Performance Improvement:**
- **Vreme izvršavanja:** 33ms (vs 10,765ms) = **326.21x speedup**
- **Broj pregledanih dokumenata:** 3,960 (vs 6,427,224) = **99.94% reduction**

---

## Upit 2: Smanjenje CO2 emisija per capita između 1990 i 2018

**Pitanje:** Koja je zemlja sa najvećim procentualnim smanjenjem CO2 emisija per capita između 1990 i 2018 godine u svakom regionu?

**Kod upita:**
```javascript
db.getCollection("indicators").aggregate([
  { 
    $match: { 
      indicator_code: "EN.GHG.CO2.PC.CE.AR5", 
      year: { $in: [1990, 2018] } 
    } 
  },
  { 
    $group: { 
      _id: { 
        country_code: "$country_code", 
        country_name: "$country_name", 
        year: "$year" 
      }, 
      value: { $first: "$value" } 
    } 
  },
  { 
    $group: { 
      _id: { 
        country_code: "$_id.country_code", 
        country_name: "$_id.country_name" 
      }, 
      values: { 
        $push: { 
          year: "$_id.year", 
          value: "$value" 
        } 
      } 
    } 
  },
  { 
    $project: { 
      _id: 1, 
      value_1990: { 
        $max: { 
          $map: { 
            input: "$values", 
            as: "v", 
            in: { 
              $cond: [
                { $eq: ["$$v.year", 1990] }, 
                "$$v.value", 
                null
              ] 
            } 
          } 
        } 
      }, 
      value_2018: { 
        $max: { 
          $map: { 
            input: "$values", 
            as: "v", 
            in: { 
              $cond: [
                { $eq: ["$$v.year", 2018] }, 
                "$$v.value", 
                null
              ] 
            } 
          } 
        } 
      } 
    } 
  },
  { 
    $match: { 
      value_1990: { $ne: null }, 
      value_2018: { $ne: null }, 
      value_1990: { $ne: 0 } 
    } 
  },
  { 
    $addFields: { 
      percentage_reduction: { 
        $multiply: [
          { 
            $divide: [
              { $subtract: ["$value_1990", "$value_2018"] }, 
              "$value_1990"
            ] 
          }, 
          100
        ] 
      } 
    } 
  },
  { 
    $lookup: { 
      from: "countries", 
      localField: "_id.country_code", 
      foreignField: "country_code", 
      as: "country_info" 
    } 
  },
  { $unwind: "$country_info" },
  { 
    $match: { 
      "country_info.region": { $not: { $type: "double" } } 
    } 
  },
  { 
    $sort: { 
      "country_info.region": 1, 
      "percentage_reduction": -1 
    } 
  },
  { 
    $group: { 
      _id: "$country_info.region", 
      top_country: { 
        $first: { 
          country_name: "$_id.country_name", 
          percentage_reduction: "$percentage_reduction" 
        } 
      } 
    } 
  },
  { 
    $project: { 
      region: "$_id", 
      top_country: "$top_country", 
      _id: 0 
    } 
  },
  { $sort: { region: 1 } }
])
```

**Optimizacija:** ✅ Targeted $match sa specific indicator_code i year $in filter  
**Rezultat izvršavanja:** Top zemlje po smanjenju CO2 emisija po regionima - Europe & Central Asia, East Asia & Pacific, Latin America & Caribbean, itd.

**Performance Improvement:**
- **Vreme izvršavanja:** 14ms (vs 12,801ms) = **914.36x speedup**
- **Broj pregledanih dokumenata:** 402 (vs 6,427,224) = **99.99% reduction**

---

## Upit 3: Top 10 zemalja po maksimalnom očekivanom životnom veku

**Pitanje:** Koje su zemlje sa najvećim maksimalnim očekivanim životnim vekom ikad zabeleženim u podacima?

**Kod upita:**
```javascript
db.getCollection("indicators").aggregate([
  { 
    $match: { 
      indicator_code: "SP.DYN.LE00.IN" 
    } 
  },
  { 
    $group: { 
      _id: { 
        country_code: "$country_code", 
        country_name: "$country_name" 
      }, 
      max_life_expectancy: { $max: "$value" } 
    } 
  },
  { 
    $sort: { 
      max_life_expectancy: -1 
    } 
  },
  { $limit: 10 },
  { 
    $project: { 
      _id: 0, 
      country_name: "$_id.country_name", 
      max_life_expectancy: { $round: ["$max_life_expectancy", 2] } 
    } 
  }
])
```

**Optimizacija:** ✅ Single field $match na indicator_code koristi compound index prefix  
**Rezultat izvršavanja:** Top 10 zemalja: Hong Kong SAR China (85.52), Japan (84.63), Macao SAR China (84.61), itd.

**Performance Improvement:**
- **Vreme izvršavanja:** 54ms (vs 10,895ms) = **201.76x speedup**
- **Broj pregledanih dokumenata:** 12,651 (vs 6,427,224) = **99.80% reduction**

---

## Upit 4: Godina sa najvećim rastom GDP-a po grupama prihoda

**Pitanje:** Koja je godina imala najveći prosečan rast GDP per capita u svakoj grupi prihoda za period 2000-2018?

**Kod upita:**
```javascript
db.getCollection("indicators").aggregate([
  { 
    $match: { 
      indicator_code: "NY.GDP.PCAP.CD", 
      year: { 
        $gte: 2000, 
        $lte: 2018 
      } 
    } 
  },
  { 
    $sort: { 
      country_code: 1, 
      year: 1 
    } 
  },
  { 
    $group: { 
      _id: "$country_code", 
      values: { 
        $push: { 
          year: "$year", 
          value: "$value" 
        } 
      } 
    } 
  },
  { 
    $addFields: { 
      yoy: { 
        $map: { 
          input: { $slice: ["$values", 1, { $size: "$values" }] }, 
          as: "curr", 
          in: { 
            year: "$$curr.year", 
            growth: { 
              $cond: [
                { 
                  $gt: [
                    { 
                      $arrayElemAt: [
                        "$values.value", 
                        { 
                          $indexOfArray: [
                            "$values.year", 
                            { $subtract: ["$$curr.year", 1] }
                          ] 
                        }
                      ] 
                    }, 
                    0
                  ] 
                }, 
                { 
                  $multiply: [
                    { 
                      $divide: [
                        { 
                          $subtract: [
                            "$$curr.value", 
                            { 
                              $arrayElemAt: [
                                "$values.value", 
                                { 
                                  $indexOfArray: [
                                    "$values.year", 
                                    { $subtract: ["$$curr.year", 1] }
                                  ] 
                                }
                              ] 
                            }
                          ] 
                        }, 
                        { 
                          $arrayElemAt: [
                            "$values.value", 
                            { 
                              $indexOfArray: [
                                "$values.year", 
                                { $subtract: ["$$curr.year", 1] }
                              ] 
                            }
                          ] 
                        }
                      ] 
                    }, 
                    100
                  ] 
                }, 
                null
              ] 
            } 
          } 
        } 
      } 
    } 
  },
  { $unwind: "$yoy" },
  { 
    $match: { 
      "yoy.growth": { $ne: null } 
    } 
  },
  { 
    $lookup: { 
      from: "countries", 
      localField: "_id", 
      foreignField: "country_code", 
      as: "country_info" 
    } 
  },
  { $unwind: "$country_info" },
  { 
    $group: { 
      _id: { 
        income_group: "$country_info.income_group", 
        year: "$yoy.year" 
      }, 
      avg_growth: { $avg: "$yoy.growth" } 
    } 
  },
  { 
    $sort: { 
      "_id.income_group": 1, 
      avg_growth: -1 
    } 
  },
  { 
    $group: { 
      _id: "$_id.income_group", 
      top_year: { 
        $first: { 
          year: "$_id.year", 
          growth: "$avg_growth" 
        } 
      } 
    } 
  },
  { 
    $project: { 
      _id: 0, 
      income_group: "$_id", 
      year: "$top_year.year", 
      growth: { $round: ["$top_year.growth", 2] } 
    } 
  },
  { $sort: { income_group: 1 } }
])
```

**Optimizacija:** ✅ Compound filter sa indicator_code i year range omogućava efikasno indeksiranje  
**Rezultat izvršavanja:** Godine sa najvećim rastom po grupama prihoda - High income (2004, 4.2%), Upper middle income (2007, 8.5%), itd.

**Performance Improvement:**
- **Vreme izvršavanja:** 213ms (vs 11,171ms) = **52.45x speedup**
- **Broj pregledanih dokumenata:** 3,960 (vs 6,427,224) = **99.94% reduction**

---

## Upit 5: Top 3 zemlje po učešću žena u radnoj snazi po regionima

**Pitanje:** Koje su top 3 zemlje po prosečnom učešću žena u radnoj snazi (2000-2018) u svakom regionu?

**Kod upita:**
```javascript
db.getCollection("indicators").aggregate([
  { 
    $match: { 
      indicator_code: "SL.TLF.CACT.FE.ZS", 
      year: { 
        $gte: 2000, 
        $lte: 2018 
      } 
    } 
  },
  { 
    $group: { 
      _id: { 
        country_code: "$country_code", 
        country_name: "$country_name" 
      }, 
      avg_female_labor: { $avg: "$value" } 
    } 
  },
  { 
    $lookup: { 
      from: "countries", 
      localField: "_id.country_code", 
      foreignField: "country_code", 
      as: "country_info" 
    } 
  },
  { $unwind: "$country_info" },
  { 
    $match: { 
      "country_info.region": { $not: { $type: "double" } } 
    } 
  },
  { 
    $group: { 
      _id: "$country_info.region", 
      countries: { 
        $push: { 
          country_name: "$_id.country_name", 
          avg_female_labor: "$avg_female_labor" 
        } 
      } 
    } 
  },
  { $unwind: "$countries" },
  { 
    $sort: { 
      "_id": 1, 
      "countries.avg_female_labor": -1 
    } 
  },
  { 
    $group: { 
      _id: "$_id", 
      countries: { $push: "$countries" } 
    } 
  },
  { 
    $project: { 
      region: "$_id", 
      top3_countries: { $slice: ["$countries", 3] }, 
      _id: 0 
    } 
  },
  { $sort: { region: 1 } }
])
```

**Optimizacija:** ✅ Precizni $match filter koristi compound index za indicator_code i year range  
**Rezultat izvršavanja:** Top 3 zemlje po regionima - Sub-Saharan Africa: Rwanda, Burundi, Tanzania; East Asia & Pacific: Cambodia, Vietnam, Thailand; itd.

**Performance Improvement:**
- **Vreme izvršavanja:** 22ms (vs 10,034ms) = **456.09x speedup**
- **Broj pregledanih dokumenata:** 3,515 (vs 6,427,224) = **99.95% reduction**

---

## Napomene o optimizaciji

### Ključne tehnike optimizacije:

1. **Compound Index Strategy:**
   ```javascript
   db.indicators.createIndex({
     "indicator_code": 1, 
     "year": 1, 
     "country_code": 1
   })
   ```

2. **Early Filtering Pattern:**
   - Sve optimizovane verzije počinju sa `$match` operatorom
   - Koriste se field-ovi iz compound index-a
   - Minimizuje broj dokumenata koji prolaze kroz pipeline

3. **Index-Friendly Operations:**
   - Range queries sa `$gte`, `$lte` 
   - Equality matches na indexed fields
   - `$in` operator za discrete values

### Ukupna performansa:

- **Prosečno vreme izvršavanja:** ~67ms (vs ~11s)
- **Prosečan speedup:** **390x faster**
- **Prosečno smanjenje dokumenata:** **99.9%**
- **Ukupno vreme za sve upite:** ~336ms (vs ~55s)

### Sravnjenje rezultata:

- **100% EXACT MATCH** - Identični rezultati kao neoptimizovane verzije
- **Potpuna konzistentnost** podataka
- **Dramatičko poboljšanje performansi** bez kompromisa u tačnosti

## Struktura podataka

- **indicators**: 6,427,224 dokumenata sa **compound index** `{indicator_code: 1, year: 1, country_code: 1}`
- **countries**: pomoćna kolekcija sa standardnim `_id` indexom
- **Strategija**: IXSCAN umesto COLLSCAN za sve optimizovane upite