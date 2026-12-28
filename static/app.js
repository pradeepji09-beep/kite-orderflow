let currentIndex = 'nifty';
let currentSpotTf = '5Min';

let chartSpot, chartOptCvd, chartOptOi;
let chartFut, chartFutCvd, chartFutOi;

let seriesCandle;
let seriesGammaFlip, seriesGexHist, seriesSpotVwap, seriesCallWall, seriesPutWall;
let seriesOptDelta, seriesCeBuyCvd, seriesPeBuyCvd, seriesCeSellCvd, seriesPeSellCvd, seriesNetOptCvd;
let seriesCeOi, seriesPeOi, seriesCeOiCum, seriesPeOiCum;

let seriesFutCandle, seriesFutVwap;
let seriesFutDelta, seriesFutNetCvd, seriesFutBuyCvd, seriesFutSellCvd;
let seriesFutOi, seriesFutOiCum;

const chartOptions = {
    layout: { background: { type: 'solid', color: '#181818' }, textColor: '#d1d4dc' },
    grid: { vertLines: { color: '#2b2b43' }, horzLines: { color: '#2b2b43' } },
    crosshair: { mode: 0 },
    rightPriceScale: { borderColor: '#2b2b43' },
    timeScale: { borderColor: '#2b2b43', timeVisible: true, secondsVisible: false, rightOffset: 5 },
    handleScroll: {
        mouseWheel: false,
        pressedMouseMove: true,
        horzTouchDrag: true,
        vertTouchDrag: false
    },
    handleScale: {
        axisPressedMouseMove: {
            time: true,
            price: true
        },
        mouseWheel: true,
        pinch: true
    }
};

// Fast O(1) timestamp lookup cache & crosshair state
let chartDataByTime = new Map();
let currentHoverTime = null;
let isSyncingCrosshair = false;
let isSyncingRange = false;
let isInitialRangeSet = false;

function safeSetCrosshair(chart, series, price, timeSec) {
    if (!chart || !series) return;
    try {
        if (price != null && !isNaN(price) && timeSec) {
            chart.setCrosshairPosition(Number(price), timeSec, series);
        } else {
            chart.clearCrosshairPosition();
        }
    } catch (e) { }
}

function clearAllCrosshairs(exceptChart) {
    [chartSpot, chartOptCvd, chartOptOi, chartFut, chartFutCvd, chartFutOi].forEach(c => {
        if (c && c !== exceptChart) {
            try { c.clearCrosshairPosition(); } catch (e) { }
        }
    });
}

function syncAllCrosshairs(sourceChart, timeSec) {
    if (isSyncingCrosshair) return;
    isSyncingCrosshair = true;
    try {
        const item = chartDataByTime.get(Number(timeSec));
        if (!item) {
            clearAllCrosshairs(sourceChart);
            return;
        }

        if (sourceChart !== chartSpot && item.candle && item.candle.close != null) {
            safeSetCrosshair(chartSpot, seriesCandle, item.candle.close, timeSec);
        }
        if (sourceChart !== chartOptCvd && item.optNetCvd != null) {
            safeSetCrosshair(chartOptCvd, seriesNetOptCvd, item.optNetCvd, timeSec);
        }
        if (sourceChart !== chartOptOi && item.cePoint && item.cePoint.value != null) {
            safeSetCrosshair(chartOptOi, seriesCeOi, item.cePoint.value, timeSec);
        }
        if (sourceChart !== chartFut && item.futCandle && item.futCandle.close != null) {
            safeSetCrosshair(chartFut, seriesFutCandle, item.futCandle.close, timeSec);
        }
        if (sourceChart !== chartFutCvd && item.futCvdPt && item.futCvdPt.value != null) {
            safeSetCrosshair(chartFutCvd, seriesFutNetCvd, item.futCvdPt.value, timeSec);
        }
        if (sourceChart !== chartFutOi && item.futOiPt && item.futOiPt.value != null) {
            safeSetCrosshair(chartFutOi, seriesFutOi, item.futOiPt.value, timeSec);
        }
    } finally {
        isSyncingCrosshair = false;
    }
}

function initCharts() {
    // 1. Left Half Charts (Spot & Options)
    chartSpot = LightweightCharts.createChart(document.getElementById('tv-spot'), chartOptions);
    chartOptCvd = LightweightCharts.createChart(document.getElementById('tv-opt-cvd'), chartOptions);
    chartOptOi = LightweightCharts.createChart(document.getElementById('tv-opt-oi'), chartOptions);

    // 2. Right Half Charts (Futures & Orderflow)
    chartFut = LightweightCharts.createChart(document.getElementById('tv-fut'), chartOptions);
    chartFutCvd = LightweightCharts.createChart(document.getElementById('tv-fut-cvd'), chartOptions);
    chartFutOi = LightweightCharts.createChart(document.getElementById('tv-fut-oi'), chartOptions);

    // --- SPOT CHART ---
    seriesCandle = chartSpot.addCandlestickSeries({
        upColor: '#26a69a', downColor: '#ef5350', borderVisible: false, wickUpColor: '#26a69a', wickDownColor: '#ef5350'
    });
    seriesGammaFlip = chartSpot.addLineSeries({
        color: '#00e5ff',
        lineWidth: 2,
        priceScaleId: 'right',
        priceLineVisible: false,
        lastValueVisible: true,
        crosshairMarkerVisible: true,
        crosshairMarkerRadius: 3,
        title: '⚡ Flip'
    });
    seriesGexHist = chartSpot.addHistogramSeries({
        priceScaleId: 'gex-overlay',
        base: 0,
        priceFormat: { type: 'volume' },
        priceLineVisible: false,
        lastValueVisible: false,
        title: 'Net GEX'
    });
    chartSpot.priceScale('gex-overlay').applyOptions({
        scaleMargins: { top: 0.84, bottom: 0.01 },
        visible: false,
        borderVisible: false
    });
    seriesSpotVwap = chartSpot.addLineSeries({
        color: '#f8fafc',
        lineWidth: 2,
        priceScaleId: 'right',
        priceLineVisible: false,
        lastValueVisible: true,
        crosshairMarkerVisible: true,
        crosshairMarkerRadius: 3,
        title: 'VWAP'
    });
    seriesCallWall = chartSpot.addLineSeries({
        color: 'rgba(255, 82, 82, 0.85)',
        lineWidth: 1,
        lineStyle: 2,
        priceScaleId: 'right',
        priceLineVisible: false,
        lastValueVisible: true,
        crosshairMarkerVisible: false,
        title: '🧱 Call Γ-Wall'
    });
    seriesPutWall = chartSpot.addLineSeries({
        color: 'rgba(0, 230, 118, 0.85)',
        lineWidth: 1,
        lineStyle: 2,
        priceScaleId: 'right',
        priceLineVisible: false,
        lastValueVisible: true,
        crosshairMarkerVisible: false,
        title: '🛡️ Put Γ-Wall'
    });
    applyGexOverlayState();

    // --- COMBINED OPTIONS CVD CHART (Buy & Sell CVD in a single chart with distinct colors) ---
    // Delta histogram on Left Scale
    seriesOptDelta = chartOptCvd.addHistogramSeries({
        color: 'rgba(0, 200, 83, 0.5)', priceFormat: { type: 'volume' }, priceScaleId: 'left', title: 'Opt Net Δ'
    });
    // Distinct CVD lines on Right Scale
    seriesCeBuyCvd = chartOptCvd.addLineSeries({
        color: '#00e676', lineWidth: 1.5, priceScaleId: 'right', priceFormat: { type: 'volume' }, title: 'CE Buy CVD'
    });
    seriesPeBuyCvd = chartOptCvd.addLineSeries({
        color: '#e040fb', lineWidth: 1.5, priceScaleId: 'right', priceFormat: { type: 'volume' }, title: 'PE Buy CVD'
    });
    seriesCeSellCvd = chartOptCvd.addLineSeries({
        color: '#ff1744', lineWidth: 1.5, priceScaleId: 'right', priceFormat: { type: 'volume' }, title: 'CE Sell (Resist)'
    });
    seriesPeSellCvd = chartOptCvd.addLineSeries({
        color: '#00e5ff', lineWidth: 1.5, priceScaleId: 'right', priceFormat: { type: 'volume' }, title: 'PE Sell (Support)'
    });
    seriesNetOptCvd = chartOptCvd.addLineSeries({
        color: '#ffd600', lineWidth: 2, priceScaleId: 'right', priceFormat: { type: 'volume' }, title: 'Net Opt CVD'
    });

    // --- OPTIONS OPEN INTEREST CHART ---
    seriesCeOi = chartOptOi.addHistogramSeries({
        color: 'rgba(255, 23, 68, 0.70)', priceFormat: { type: 'volume' }, priceScaleId: 'left', title: 'CE OI Δ (Resist)'
    });
    seriesPeOi = chartOptOi.addHistogramSeries({
        color: 'rgba(0, 230, 118, 0.70)', priceFormat: { type: 'volume' }, priceScaleId: 'left', title: 'PE OI Δ (Support)'
    });
    seriesCeOiCum = chartOptOi.addLineSeries({
        color: '#ff1744', lineWidth: 1.5, priceScaleId: 'right', priceFormat: { type: 'volume' }, title: 'Cum CE OI'
    });
    seriesPeOiCum = chartOptOi.addLineSeries({
        color: '#00e676', lineWidth: 1.5, priceScaleId: 'right', priceFormat: { type: 'volume' }, title: 'Cum PE OI'
    });

    // --- FUTURES CANDLESTICK CHART ---
    seriesFutCandle = chartFut.addCandlestickSeries({
        upColor: '#26a69a', downColor: '#ef5350', borderVisible: false, wickUpColor: '#26a69a', wickDownColor: '#ef5350'
    });
    seriesFutVwap = chartFut.addLineSeries({
        color: '#f8fafc',
        lineWidth: 2,
        priceScaleId: 'right',
        priceLineVisible: false,
        lastValueVisible: true,
        crosshairMarkerVisible: true,
        crosshairMarkerRadius: 3,
        title: 'VWAP'
    });
    applyVwapOverlayState();

    // --- FUTURES CVD CHART ---
    seriesFutDelta = chartFutCvd.addHistogramSeries({
        color: 'rgba(0, 200, 83, 0.5)', priceFormat: { type: 'volume' }, priceScaleId: 'left', title: 'Fut Δ (Lots)'
    });
    seriesFutNetCvd = chartFutCvd.addLineSeries({
        color: '#ffd600', lineWidth: 2, priceScaleId: 'right', priceFormat: { type: 'volume' }, title: 'Net Fut CVD'
    });
    seriesFutBuyCvd = chartFutCvd.addLineSeries({
        color: '#00e676', lineWidth: 1, priceScaleId: 'right', priceFormat: { type: 'volume' }, title: 'Fut Buy CVD'
    });
    seriesFutSellCvd = chartFutCvd.addLineSeries({
        color: '#ff1744', lineWidth: 1, priceScaleId: 'right', priceFormat: { type: 'volume' }, title: 'Fut Sell CVD'
    });

    // --- FUTURES OPEN INTEREST CHART ---
    seriesFutOi = chartFutOi.addHistogramSeries({
        color: 'rgba(38, 198, 218, 0.7)', priceFormat: { type: 'volume' }, priceScaleId: 'left', title: 'Fut OI Δ'
    });
    seriesFutOiCum = chartFutOi.addLineSeries({
        color: '#00e5ff', lineWidth: 2, priceScaleId: 'right', priceFormat: { type: 'volume' }, title: 'Cum Fut OI'
    });

    // Configure dual visible price scales on all 6 charts for perfect cross-panel alignment
    const allCharts = [chartSpot, chartOptCvd, chartOptOi, chartFut, chartFutCvd, chartFutOi];
    allCharts.forEach(c => {
        c.priceScale('left').applyOptions({ visible: true });
        c.priceScale('right').applyOptions({ visible: true });
    });

    // Crosshair listeners with immediate inspection banner update
    allCharts.forEach(srcChart => {
        srcChart.subscribeCrosshairMove(param => {
            if (isSyncingCrosshair) return;
            if (param && param.time) {
                currentHoverTime = param.time;
                updateInspectorBanners(param.time);
                syncAllCrosshairs(srcChart, param.time);
            } else {
                currentHoverTime = null;
                clearAllCrosshairs(srcChart);
                updateInspectorBanners(null);
            }
        });
    });

    // Synchronize time scale ranges across all 6 charts simultaneously via LogicalRange (preserves bar span during mouse drag)
    allCharts.forEach(srcChart => {
        srcChart.timeScale().subscribeVisibleLogicalRangeChange(range => {
            if (!range || isSyncingRange) return;
            isSyncingRange = true;
            allCharts.forEach(tgtChart => {
                if (tgtChart !== srcChart) {
                    try {
                        tgtChart.timeScale().setVisibleLogicalRange(range);
                    } catch (e) { }
                }
            });
            isSyncingRange = false;
        });
    });
}

function handleResize() {
    const pairs = [
        [chartSpot, 'tv-spot'],
        [chartOptCvd, 'tv-opt-cvd'],
        [chartOptOi, 'tv-opt-oi'],
        [chartFut, 'tv-fut'],
        [chartFutCvd, 'tv-fut-cvd'],
        [chartFutOi, 'tv-fut-oi']
    ];
    pairs.forEach(([chart, id]) => {
        const el = document.getElementById(id);
        if (chart && el && el.clientWidth > 0 && el.clientHeight > 0) {
            chart.applyOptions({ width: el.clientWidth, height: el.clientHeight });
        }
    });
    if (typeof syncShadedBoxes === 'function') syncShadedBoxes();
    if (typeof updateStrikeOiBoard === 'function') updateStrikeOiBoard(currentHoverTime);
}
window.addEventListener('resize', handleResize);

// ================= DYNAMIC SUBCHART HIDE / MOVE BELOW MANAGER =================
const SUBCHART_STORAGE_KEY = 'orderflow_subchart_layout_v1';
const SUBCHART_META = {
    'opt-cvd': { cardId: 'card-opt-cvd', homeId: 'left-grid-half', btnId: 'btn-move-opt-cvd', label: 'Options CVD', nextSiblingCardId: 'card-opt-oi' },
    'opt-oi': { cardId: 'card-opt-oi', homeId: 'left-grid-half', btnId: 'btn-move-opt-oi', label: 'Options OI Δ', nextSiblingCardId: null },
    'fut-cvd': { cardId: 'card-fut-cvd', homeId: 'right-grid-half', btnId: 'btn-move-fut-cvd', label: 'Futures CVD', nextSiblingCardId: 'card-fut-oi' },
    'fut-oi': { cardId: 'card-fut-oi', homeId: 'right-grid-half', btnId: 'btn-move-fut-oi', label: 'Futures OI Δ', nextSiblingCardId: null }
};

let subchartState = { 'opt-cvd': 'inline', 'opt-oi': 'inline', 'fut-cvd': 'inline', 'fut-oi': 'inline' };
try {
    const savedLayout = localStorage.getItem(SUBCHART_STORAGE_KEY);
    if (savedLayout) {
        const parsed = JSON.parse(savedLayout);
        Object.keys(SUBCHART_META).forEach(k => {
            if (parsed[k] === 'inline' || parsed[k] === 'below' || parsed[k] === 'hidden') {
                subchartState[k] = parsed[k];
            }
        });
    }
} catch (e) { }

function saveSubchartState() {
    try {
        localStorage.setItem(SUBCHART_STORAGE_KEY, JSON.stringify(subchartState));
    } catch (e) { }
}

function applySubchartLayouts() {
    const dockedSection = document.getElementById('docked-subcharts-section');
    const dockedGrid = document.getElementById('docked-subcharts-grid');
    const hiddenBar = document.getElementById('hidden-subcharts-bar');
    if (!dockedSection || !dockedGrid) return;

    let belowCount = 0;
    const hiddenKeys = [];

    Object.entries(SUBCHART_META).forEach(([key, meta]) => {
        const mode = subchartState[key] || 'inline';
        const card = document.getElementById(meta.cardId);
        const home = document.getElementById(meta.homeId);
        const moveBtn = document.getElementById(meta.btnId);
        if (!card || !home) return;

        if (mode === 'hidden') {
            card.style.display = 'none';
            hiddenKeys.push(key);
        } else if (mode === 'below') {
            card.style.display = 'block';
            if (card.parentElement !== dockedGrid) {
                dockedGrid.appendChild(card);
            }
            if (moveBtn) moveBtn.textContent = '⬆ Up';
            belowCount++;
        } else {
            card.style.display = 'block';
            if (card.parentElement !== home) {
                const nextSib = meta.nextSiblingCardId ? document.getElementById(meta.nextSiblingCardId) : null;
                if (nextSib && nextSib.parentElement === home) {
                    home.insertBefore(card, nextSib);
                } else {
                    home.appendChild(card);
                }
            }
            if (moveBtn) moveBtn.textContent = '⬇ Below';
        }
    });

    // Show/hide Docked Below section
    dockedSection.style.display = belowCount > 0 ? 'block' : 'none';

    // Show/hide Hidden Restore bar
    if (hiddenBar) {
        if (hiddenKeys.length > 0) {
            hiddenBar.style.display = 'flex';
            const pills = hiddenKeys.map(k =>
                `<button class="subchart-btn" onclick="showSubchart('${k}')" style="color:#00e5ff; border-color:#00e5ff; padding:2px 8px;">+ ${SUBCHART_META[k].label}</button>`
            ).join('');
            hiddenBar.innerHTML = `<span style="color:#94a3b8; font-weight:bold;">Hidden Subcharts:</span> ${pills} <button class="subchart-btn" onclick="setAllSubchartsLayout('inline')" style="color:#00e676; border-color:#00e676; padding:2px 8px; margin-left:auto;">Show All Inline</button>`;
        } else {
            hiddenBar.style.display = 'none';
            hiddenBar.innerHTML = '';
        }
    }

    // Auto-expand Spot & Futures main candlesticks when subcharts are moved below or hidden
    const leftInline = ['opt-cvd', 'opt-oi'].filter(k => subchartState[k] === 'inline').length;
    const rightInline = ['fut-cvd', 'fut-oi'].filter(k => subchartState[k] === 'inline').length;
    const spotEl = document.getElementById('tv-spot');
    const futEl = document.getElementById('tv-fut');
    if (spotEl) {
        spotEl.style.height = leftInline === 0 ? '490px' : (leftInline === 1 ? '390px' : '310px');
    }
    if (futEl) {
        futEl.style.height = rightInline === 0 ? '490px' : (rightInline === 1 ? '390px' : '310px');
    }

    // Update top toolbar cycle button label
    const layoutBtn = document.getElementById('subcharts-layout-btn');
    if (layoutBtn) {
        const modes = Object.values(subchartState);
        if (modes.every(m => m === 'below')) {
            layoutBtn.textContent = '📉 Subcharts: Below';
            layoutBtn.style.color = '#ffd600';
        } else if (modes.every(m => m === 'hidden')) {
            layoutBtn.textContent = '🚫 Subcharts: Hidden';
            layoutBtn.style.color = '#ff9100';
        } else if (modes.every(m => m === 'inline')) {
            layoutBtn.textContent = '📉 Subcharts: Inline';
            layoutBtn.style.color = '#00e5ff';
        } else {
            layoutBtn.textContent = '📉 Subcharts: Custom';
            layoutBtn.style.color = '#b388ff';
        }
    }

    requestAnimationFrame(() => handleResize());
}

function toggleSubchartDock(key) {
    subchartState[key] = subchartState[key] === 'below' ? 'inline' : 'below';
    saveSubchartState();
    applySubchartLayouts();
}

function hideSubchart(key) {
    subchartState[key] = 'hidden';
    saveSubchartState();
    applySubchartLayouts();
}

function showSubchart(key) {
    subchartState[key] = 'inline';
    saveSubchartState();
    applySubchartLayouts();
}

function setAllSubchartsLayout(mode) {
    Object.keys(SUBCHART_META).forEach(k => { subchartState[k] = mode; });
    saveSubchartState();
    applySubchartLayouts();
}

function cycleAllSubchartsLayout() {
    const modes = Object.values(subchartState);
    if (modes.every(m => m === 'inline')) {
        setAllSubchartsLayout('below');
    } else if (modes.every(m => m === 'below')) {
        setAllSubchartsLayout('hidden');
    } else {
        setAllSubchartsLayout('inline');
    }
}

function updateInspectorBanners(timeSec) {
    if (!latestChartData) return;
    if (!timeSec && latestChartData.candles && latestChartData.candles.length > 0) {
        timeSec = latestChartData.candles[latestChartData.candles.length - 1].time;
    }
    if (!timeSec) return;

    const tNum = Number(timeSec);
    const item = chartDataByTime.get(tNum);

    // 1. Spot Candlestick Banner (+ VWAP, Gamma Flip & Net GEX readout)
    const spotInfoEl = document.getElementById('spot-bar-info');
    if (spotInfoEl && item && item.candle) {
        const c = item.candle;
        const col = c.close >= c.open ? '#00e676' : '#ff5252';
        let extraHtml = '';
        if (showVwapOverlay && item.spotVwap != null) {
            extraHtml += ` &bull; <span style="color:#f8fafc; font-weight:bold;">VWAP: ${Number(item.spotVwap).toFixed(1)}</span>`;
        }
        const fr = latestChartData.strike_oi_frames ? latestChartData.strike_oi_frames[String(tNum)] : null;
        if (showGexOverlay && fr) {
            const isPos = fr.gx >= 0;
            const gCol = isPos ? '#00e5ff' : '#ff9100';
            const flTxt = fr.fl != null ? fr.fl.toFixed(1) : '--';
            const gvTxt = fr.gv != null ? `${fr.gv >= 0 ? '+' : ''}${formatLotsShort(fr.gv)}` : (isPos ? '+Pos' : '-Neg');
            const pwTxt = fr.pw != null ? fr.pw : '--';
            const cwTxt = fr.cw != null ? fr.cw : '--';
            extraHtml += ` &bull; <span style="color:${gCol}; font-weight:bold;">⚡Flip: ${flTxt} (${gvTxt})</span>`;
            extraHtml += ` &bull; <span style="color:#00e676;">🛡️PW:${pwTxt}</span>/<span style="color:#ff5252;">🧱CW:${cwTxt}</span>`;
        }
        spotInfoEl.innerHTML = `O: <span>${c.open.toFixed(1)}</span> &bull; H: <span>${c.high.toFixed(1)}</span> &bull; L: <span>${c.low.toFixed(1)}</span> &bull; C: <strong style="color:${col};">${c.close.toFixed(1)}</strong>${extraHtml}`;
    }

    // 2. Options CVD Inspection Banner (Combined)
    const optCvdInfoEl = document.getElementById('opt-cvd-info');
    if (optCvdInfoEl) {
        const buyPt = item ? item.buyPt : (latestChartData.ce_buy_cvd ? latestChartData.ce_buy_cvd.find(d => d.time === tNum) : null);
        const sellPt = item ? item.sellPt : (latestChartData.ce_sell_cvd ? latestChartData.ce_sell_cvd.find(d => d.time === tNum) : null);

        if (buyPt || sellPt) {
            const cbL = buyPt ? Math.round(buyPt.ce_buy_lots) : 0;
            const pbL = buyPt ? Math.round(buyPt.pe_buy_lots) : 0;
            const csL = sellPt ? Math.round(sellPt.ce_sell_lots) : 0;
            const psL = sellPt ? Math.round(sellPt.pe_sell_lots) : 0;

            const netOptCvd = (buyPt && buyPt.net_buy_cvd != null) ? buyPt.net_buy_cvd : 0;
            const netCol = netOptCvd >= 0 ? '#00e676' : '#ff5252';

            const conf = (buyPt && buyPt.confluence) ? `<span style="background:rgba(255,214,0,0.15); color:#ffd600; padding:1px 6px; border-radius:3px; font-weight:bold;">[${buyPt.confluence}]</span>` : '';

            optCvdInfoEl.innerHTML = `CE Buy: <span style="color:#00e676;">+${cbL.toLocaleString()}L</span> &bull; PE Buy: <span style="color:#e040fb;">+${pbL.toLocaleString()}L</span> &bull; CE Sell: <span style="color:#ff1744;">-${csL.toLocaleString()}L</span> &bull; PE Sell: <span style="color:#00e5ff;">+${psL.toLocaleString()}L</span> &bull; Net: <strong style="color:${netCol};">${netOptCvd >= 0 ? '+' : ''}${Math.round(netOptCvd).toLocaleString()}L</strong> ${conf}`;
        }
    }

    // 3. Options Open Interest Banner
    const optOiInfoEl = document.getElementById('opt-oi-info');
    if (optOiInfoEl) {
        const pePoint = item ? item.pePoint : (latestChartData.pe_oi ? latestChartData.pe_oi.find(p => p.time === tNum) : null);
        const cePoint = item ? item.cePoint : (latestChartData.ce_oi ? latestChartData.ce_oi.find(c => c.time === tNum) : null);

        if (pePoint || cePoint) {
            const ceOiLots = cePoint ? Math.round(cePoint.value) : 0;
            const peOiLots = pePoint ? Math.round(pePoint.value) : 0;
            const oiDiffLots = peOiLots - ceOiLots;
            const diffCol = oiDiffLots >= 0 ? '#00e676' : '#ff1744';

            const ceTag = cePoint && cePoint.ce_quad_lbl ? `<span style="color:#ff5252; font-weight:bold;">[${cePoint.ce_quad_lbl}]</span>` : '';
            const peTag = pePoint && pePoint.pe_quad_lbl ? `<span style="color:#00e676; font-weight:bold;">[${pePoint.pe_quad_lbl}]</span>` : '';

            optOiInfoEl.innerHTML = `CE OI Δ: <span style="color:#ff1744;">${ceOiLots >= 0 ? '+' : ''}${ceOiLots.toLocaleString()}L</span> ${ceTag} &bull; PE OI Δ: <span style="color:#00e676;">${peOiLots >= 0 ? '+' : ''}${peOiLots.toLocaleString()}L</span> ${peTag} &bull; Diff: <strong style="color:${diffCol};">${oiDiffLots >= 0 ? '+' : ''}${oiDiffLots.toLocaleString()}L</strong>`;
        }
    }

    // 4. Futures Candlestick Banner (+ Futures VWAP readout)
    const futBarInfoEl = document.getElementById('fut-bar-info');
    if (futBarInfoEl && item && item.futCandle) {
        const fc = item.futCandle;
        const fcol = fc.close >= fc.open ? '#00e676' : '#ff5252';
        let vwapHtml = '';
        if (showVwapOverlay && item.futVwap != null) {
            vwapHtml = ` &bull; <span style="color:#f8fafc; font-weight:bold;">VWAP: ${Number(item.futVwap).toFixed(1)}</span>`;
        }
        let sigBadge = '';
        if (fc.signal) {
            sigBadge = ` &bull; <span style="background:rgba(255,255,255,0.08); color:${fc.signal_col || '#ffd600'}; padding:1px 6px; border-radius:3px; font-weight:bold; border:1px solid ${fc.signal_col || '#ffd600'}; font-size:10px;">${fc.signal}</span>`;
        }
        futBarInfoEl.innerHTML = `O: <span>${fc.open.toFixed(1)}</span> &bull; H: <span>${fc.high.toFixed(1)}</span> &bull; L: <span>${fc.low.toFixed(1)}</span> &bull; C: <strong style="color:${fcol};">${fc.close.toFixed(1)}</strong>${vwapHtml}${sigBadge}`;
    }

    // 5. Futures CVD Banner
    const futCvdInfoEl = document.getElementById('fut-cvd-info');
    if (futCvdInfoEl && item && item.futCvdPt) {
        const fcvd = item.futCvdPt;
        const fdL = fcvd.delta_lots != null ? Math.round(fcvd.delta_lots) : 0;
        const fbL = fcvd.buy_lots != null ? Math.round(fcvd.buy_lots) : 0;
        const fsL = fcvd.sell_lots != null ? Math.round(fcvd.sell_lots) : 0;
        const fVal = Math.round(fcvd.value);
        const fCol = fVal >= 0 ? '#ffd600' : '#ff5252';
        const dCol = fdL >= 0 ? '#00e676' : '#ff5252';
        let extraBadge = '';
        if (fcvd.is_3x) extraBadge += ` <span style="color:#00ff66; font-weight:bold;">[⚡3x Δ]</span>`;
        if (fcvd.is_abs_bull) extraBadge += ` <span style="color:#00e5ff; font-weight:bold;">[🧊 Bull Abs]</span>`;
        if (fcvd.is_abs_bear) extraBadge += ` <span style="color:#ff1744; font-weight:bold;">[🧊 Bear Abs]</span>`;
        if (fcvd.is_div_bull) extraBadge += ` <span style="color:#e040fb; font-weight:bold;">[Bull DIV]</span>`;
        if (fcvd.is_div_bear) extraBadge += ` <span style="color:#e040fb; font-weight:bold;">[Bear DIV]</span>`;
        if (fcvd.is_exh_bull) extraBadge += ` <span style="color:#00e5ff; font-weight:bold;">[Seller EXH]</span>`;
        if (fcvd.is_exh_bear) extraBadge += ` <span style="color:#ff6d00; font-weight:bold;">[Buyer EXH]</span>`;

        futCvdInfoEl.innerHTML = `Fut Δ: <span style="color:${dCol};">${fdL >= 0 ? '+' : ''}${fdL.toLocaleString()}L</span> (Buy: ${fbL.toLocaleString()}L / Sell: ${fsL.toLocaleString()}L) &bull; Net CVD: <strong style="color:${fCol};">${fVal >= 0 ? '+' : ''}${fVal.toLocaleString()}L</strong>${extraBadge}`;
    }

    // 6. Futures OI Banner
    const futOiInfoEl = document.getElementById('fut-oi-info');
    if (futOiInfoEl && item && item.futOiPt) {
        const foi = item.futOiPt;
        const foiVal = Math.round(foi.value);
        const foiCum = foi.oi_cum != null ? Math.round(foi.oi_cum) : 0;
        const foiTot = foi.oi_total != null ? Math.round(foi.oi_total) : 0;
        const foiCol = foiVal >= 0 ? '#00e676' : '#ff5252';
        let tag = foi.regime_lbl ? `<span style="color:${foi.regime_col || '#00e5ff'}; font-weight:bold;">[${foi.regime_lbl}]</span>` : '';
        let rapidBadge = '';
        if (foi.is_rapid_oi) {
            rapidBadge = ` &bull; <span style="background:rgba(255,215,0,0.18); color:#ffd600; padding:1px 6px; border-radius:3px; font-weight:bold; border:1px solid #ffd600;">⚡ Rapid OI (${foi.foi_z}σ)</span>`;
        }

        futOiInfoEl.innerHTML = `Fut OI Δ: <span style="color:${foiCol};">${foiVal >= 0 ? '+' : ''}${foiVal.toLocaleString()}L</span> ${tag} &bull; Cum: <span style="color:#00e5ff;">${foiCum >= 0 ? '+' : ''}${foiCum.toLocaleString()}L</span> &bull; Total: <strong>${foiTot.toLocaleString()}L</strong>${rapidBadge}`;
    }

    // 7. Aggressive Options, Futures & NSE EOD Participant OI Dashboards (Bottom)
    updateBottomOrderflowDashboard(timeSec);
    updateBottomFuturesDashboard(timeSec);
    if (typeof updateNseParticipantOiPanel === 'function') {
        updateNseParticipantOiPanel(timeSec);
    }
    updateStrikeOiBoard(timeSec);
}

let nseParticipantData = null;
let nseParticipantPinnedIdx = null;
let nseParticipantLastFetch = 0;

function formatNseContracts(val) {
    const n = Number(val) || 0;
    const sign = n > 0 ? '+' : n < 0 ? '-' : '';
    const abs = Math.abs(n);
    if (abs >= 100000) return `${sign}${(abs / 1000).toFixed(0)}K`;
    if (abs >= 1000) return `${sign}${(abs / 1000).toFixed(1)}K`;
    return `${sign}${abs}`;
}

function buildNseBarCellHtml(dodVal, netVal, maxAbs, kindLabel) {
    const dod = Number(dodVal) || 0;
    const net = Number(netVal) || 0;
    const col = dod > 0 ? '#00e676' : dod < 0 ? '#ff5252' : '#94a3b8';
    const pct = Math.min(50, Math.round((Math.abs(dod) / Math.max(1, maxAbs)) * 50));
    const leftPct = dod >= 0 ? 50 : 50 - pct;
    const titleText = `${kindLabel}: DoD ${dod >= 0 ? '+' : ''}${dod.toLocaleString()} | Total Net ${net >= 0 ? '+' : ''}${net.toLocaleString()} contracts`;
    return `
        <div title="${titleText}" style="display:flex; flex-direction:column; gap:2px;">
            <div style="text-align:center; font-size:10px; font-weight:bold; color:${col}; line-height:1;">
                ${formatNseContracts(dod)}
            </div>
            <div style="position:relative; height:5px; background:#1c2333; border-radius:2px; overflow:hidden;">
                <div style="position:absolute; left:50%; top:0; bottom:0; width:1px; background:#475569; z-index:1;"></div>
                <div style="position:absolute; left:${leftPct}%; top:0; bottom:0; width:${pct}%; background:${col};"></div>
            </div>
        </div>
    `;
}

async function fetchNseParticipantOi() {
    try {
        const res = await fetch('/api/nse/participant-oi');
        if (!res.ok) return;
        const json = await res.json();
        if (json && Array.isArray(json.days) && json.days.length > 0) {
            nseParticipantData = json;
            nseParticipantLastFetch = Date.now();
            updateNseParticipantOiPanel(currentHoverTime);
        }
    } catch (e) { }
}

function stepNseParticipantDate(delta) {
    if (!nseParticipantData || !Array.isArray(nseParticipantData.days) || nseParticipantData.days.length === 0) return;
    const total = nseParticipantData.days.length;
    const curIdx = (nseParticipantPinnedIdx != null) ? nseParticipantPinnedIdx : (total - 1);
    const nextIdx = Math.max(0, Math.min(total - 1, curIdx + delta));
    // Stepping right past the latest day returns to automatic crosshair/session date tracking
    nseParticipantPinnedIdx = (delta > 0 && curIdx === total - 1) ? null : nextIdx;
    updateNseParticipantOiPanel(currentHoverTime);
}

function updateNseParticipantOiPanel(timeSec) {
    const rowsEl = document.getElementById('nse-oi-rows');
    const dateBadgeEl = document.getElementById('nse-oi-date-badge');
    const syncNoteEl = document.getElementById('nse-oi-sync-note');
    if (!rowsEl || !dateBadgeEl) return;

    if (!nseParticipantData || !Array.isArray(nseParticipantData.days) || nseParticipantData.days.length === 0) {
        return;
    }

    const days = nseParticipantData.days;
    let selectedIdx = days.length - 1;
    let isMatchedSession = false;

    if (nseParticipantPinnedIdx != null && nseParticipantPinnedIdx >= 0 && nseParticipantPinnedIdx < days.length) {
        selectedIdx = nseParticipantPinnedIdx;
        isMatchedSession = true;
    } else {
        let targetSec = timeSec;
        if (!targetSec && latestChartData && latestChartData.candles && latestChartData.candles.length > 0) {
            targetSec = latestChartData.candles[latestChartData.candles.length - 1].time;
        }
        if (targetSec) {
            const isoDate = new Date(Number(targetSec) * 1000).toISOString().slice(0, 10);
            const foundIdx = days.findIndex(d => d.date === isoDate);
            if (foundIdx >= 0) {
                selectedIdx = foundIdx;
                isMatchedSession = true;
            }
        }
    }

    const entry = days[selectedIdx];
    const fmtShort = dStr => (dStr && dStr.length === 10) ? `${dStr.slice(8, 10)}/${dStr.slice(5, 7)}` : '--';
    dateBadgeEl.textContent = isMatchedSession
        ? `EOD ${fmtShort(entry.date)} vs ${fmtShort(entry.prev_date)}`
        : `Latest EOD ${fmtShort(entry.date)} (vs ${fmtShort(entry.prev_date)})`;
    dateBadgeEl.style.borderColor = (nseParticipantPinnedIdx != null) ? '#ffd600' : '#00e5ff';
    dateBadgeEl.style.color = (nseParticipantPinnedIdx != null) ? '#ffd600' : '#00e5ff';

    const prevBtn = document.getElementById('nse-oi-prev');
    const nextBtn = document.getElementById('nse-oi-next');
    if (prevBtn) prevBtn.style.opacity = selectedIdx <= 0 ? '0.4' : '1';
    if (nextBtn) nextBtn.style.opacity = (selectedIdx >= days.length - 1 && nseParticipantPinnedIdx == null) ? '0.4' : '1';

    // Update alignment strip comparing FII+Pro Futures DoD with that exact date's Futures/Options aggressive flow
    if (syncNoteEl) {
        const fiiProFut = Number(entry.fii_pro_fut_dod) || 0;
        const fiiProCe = Number(entry.fii_pro_ce_dod) || 0;
        const fiiProPe = Number(entry.fii_pro_pe_dod) || 0;

        let dayFutNet = null;
        if (latestChartData && Array.isArray(latestChartData.fut_cvd)) {
            let futSum = 0;
            let foundBars = 0;
            for (const pt of latestChartData.fut_cvd) {
                if (new Date(Number(pt.time) * 1000).toISOString().slice(0, 10) === entry.date) {
                    futSum += Number(pt.net_cr) || 0;
                    foundBars++;
                }
            }
            if (foundBars > 0) dayFutNet = futSum;
        }

        let badgeText = 'Prior EOD';
        let badgeCol = '#94a3b8';
        if (isMatchedSession && dayFutNet != null) {
            const flowSign = dayFutNet >= 0 ? 1 : -1;
            const eodSign = fiiProFut >= 0 ? 1 : -1;
            if (Math.abs(fiiProFut) < 500) {
                badgeText = 'Flat EOD Fut';
                badgeCol = '#ffd600';
            } else if (flowSign === eodSign) {
                badgeText = flowSign > 0 ? 'Fut Agrees (Bullish)' : 'Fut Agrees (Bearish)';
                badgeCol = '#00e676';
            } else {
                badgeText = 'Fut Diverges vs Flow';
                badgeCol = '#ff9100';
            }
        }
        syncNoteEl.innerHTML = `
            <span>FII+Pro: <strong style="color:${fiiProFut >= 0 ? '#00e676' : '#ff5252'};">Fut ${formatNseContracts(fiiProFut)}</strong> &bull; CE ${formatNseContracts(fiiProCe)} &bull; PE ${formatNseContracts(fiiProPe)}</span>
            <span id="nse-oi-align-badge" style="padding:1px 5px; border-radius:3px; font-weight:bold; border:1px solid ${badgeCol}; color:${badgeCol}; white-space:nowrap;">${badgeText}</span>
        `;
    }

    const order = [
        { key: 'FII', color: '#ffca28' },
        { key: 'Pro', color: '#00e5ff' },
        { key: 'DII', color: '#b388ff' },
        { key: 'Client', color: '#cbd5e1' }
    ];
    const maxFut = Math.max(1, Number(entry.max_fut_abs) || 1);
    const maxOpt = Math.max(1, Number(entry.max_opt_abs) || 1);

    rowsEl.innerHTML = order.map(({ key, color }) => {
        const p = (entry.participants && entry.participants[key]) || {};
        return `
            <div style="display:grid; grid-template-columns:44px 1fr 1fr 1fr; gap:6px; align-items:center;">
                <span style="font-size:10.5px; font-weight:bold; color:${color};">${key}</span>
                ${buildNseBarCellHtml(p.fut_dod, p.fut_net, maxFut, `${key} Idx Fut`)}
                ${buildNseBarCellHtml(p.ce_dod, p.ce_net, maxOpt, `${key} Idx CE`)}
                ${buildNseBarCellHtml(p.pe_dod, p.pe_net, maxOpt, `${key} Idx PE`)}
            </div>
        `;
    }).join('');
}

function updateBottomOrderflowDashboard(timeSec) {
    if (!latestChartData) return;

    // 1. Session Context (Right Card) - Updated from latestChartData.session_orderflow
    const s = latestChartData.session_orderflow;
    if (s) {
        const ceBuyCr = s.ce_buy_cr != null ? Number(s.ce_buy_cr).toFixed(2) : "0.00";
        const ceSellCr = s.ce_sell_cr != null ? Number(s.ce_sell_cr).toFixed(2) : "0.00";
        const peBuyCr = s.pe_buy_cr != null ? Number(s.pe_buy_cr).toFixed(2) : "0.00";
        const peSellCr = s.pe_sell_cr != null ? Number(s.pe_sell_cr).toFixed(2) : "0.00";
        const ceMarginCr = s.ce_margin_cr != null ? Number(s.ce_margin_cr).toFixed(1) : "0.0";
        const peMarginCr = s.pe_margin_cr != null ? Number(s.pe_margin_cr).toFixed(1) : "0.0";

        const netForceCr = s.net_force_cr != null ? Number(s.net_force_cr) : 0;
        const bullPct = s.bull_pct != null ? Number(s.bull_pct) : 50;

        setElText('of-s-ce-buy', ceBuyCr);
        setElText('of-s-ce-sell', ceSellCr);
        setElText('of-s-pe-buy', peBuyCr);
        setElText('of-s-pe-sell', peSellCr);
        setElText('of-s-ce-margin', ceMarginCr);
        setElText('of-s-pe-margin', peMarginCr);

        // Session Call Bar
        const totCe = (Number(s.ce_buy_cr) || 0) + (Number(s.ce_sell_cr) || 0);
        const ceBuyPct = totCe > 0 ? ((Number(s.ce_buy_cr) / totCe) * 100).toFixed(1) : 50;
        const ceBarBuy = document.getElementById('of-s-ce-bar-buy');
        const ceBarSell = document.getElementById('of-s-ce-bar-sell');
        if (ceBarBuy && ceBarSell) {
            ceBarBuy.style.width = `${ceBuyPct}%`;
            ceBarSell.style.width = `${100 - ceBuyPct}%`;
        }

        // Session Put Bar
        const totPe = (Number(s.pe_buy_cr) || 0) + (Number(s.pe_sell_cr) || 0);
        const peBuyPct = totPe > 0 ? ((Number(s.pe_buy_cr) / totPe) * 100).toFixed(1) : 50;
        const peBarBuy = document.getElementById('of-s-pe-bar-buy');
        const peBarSell = document.getElementById('of-s-pe-bar-sell');
        if (peBarBuy && peBarSell) {
            peBarBuy.style.width = `${peBuyPct}%`;
            peBarSell.style.width = `${100 - peBuyPct}%`;
        }

        // Session Net Flow Badge & Bias
        const sNetBadge = document.getElementById('of-s-net-badge');
        if (sNetBadge) {
            const netSign = netForceCr >= 0 ? '+' : '';
            const netCol = netForceCr >= 0 ? '#00e676' : '#ff1744';
            sNetBadge.style.color = netCol;
            sNetBadge.innerHTML = `${netSign}₹${netForceCr.toFixed(2)} Cr (<span style="color:#00e676;">${bullPct}% Bull</span> / <span style="color:#ff1744;">${(100 - bullPct).toFixed(1)}% Bear</span>)`;
        }

        const sBiasBadge = document.getElementById('of-s-bias-badge');
        if (sBiasBadge && s.bias_lbl) {
            sBiasBadge.textContent = s.bias_lbl;
            sBiasBadge.style.color = s.bias_col || '#ffd600';
            sBiasBadge.style.borderColor = s.bias_col || '#ffd600';
            sBiasBadge.style.background = s.bias_col === '#00e676' ? 'rgba(0, 230, 118, 0.15)' : s.bias_col === '#ff1744' ? 'rgba(255, 23, 68, 0.15)' : 'rgba(255, 214, 0, 0.15)';
        }
    }

    // 2. Active / Hovered Candle (Left Card)
    if (!timeSec && latestChartData.candles && latestChartData.candles.length > 0) {
        timeSec = latestChartData.candles[latestChartData.candles.length - 1].time;
    }
    if (!timeSec) return;

    const tNum = Number(timeSec);
    const item = chartDataByTime.get(tNum);
    const isLiveBar = latestChartData.candles && latestChartData.candles.length > 0 && tNum === latestChartData.candles[latestChartData.candles.length - 1].time;

    // Time & Header
    const d = new Date(tNum * 1000);
    const hrs = String(d.getUTCHours()).padStart(2, '0');
    const mins = String(d.getUTCMinutes()).padStart(2, '0');
    const timeStr = `${hrs}:${mins}`;

    const headingEl = document.getElementById('of-candle-heading');
    if (headingEl) {
        headingEl.textContent = isLiveBar ? 'Live Active Candle Flow' : 'Hovered Candle Flow';
    }
    const timeBadgeEl = document.getElementById('of-candle-time-badge');
    if (timeBadgeEl) {
        timeBadgeEl.textContent = isLiveBar ? `LIVE ${timeStr}` : timeStr;
        timeBadgeEl.style.borderColor = isLiveBar ? '#00e676' : '#00e5ff';
        timeBadgeEl.style.color = isLiveBar ? '#00e676' : '#00e5ff';
        timeBadgeEl.style.background = isLiveBar ? 'rgba(0, 230, 118, 0.12)' : 'rgba(0, 229, 255, 0.12)';
    }

    const buyPt = item ? item.buyPt : null;
    const sellPt = item ? item.sellPt : null;

    const ceBuyCr = (buyPt && buyPt.ce_buy_cr != null) ? Number(buyPt.ce_buy_cr) : 0;
    const peBuyCr = (buyPt && buyPt.pe_buy_cr != null) ? Number(buyPt.pe_buy_cr) : 0;
    const ceSellCr = (sellPt && sellPt.ce_sell_cr != null) ? Number(sellPt.ce_sell_cr) : 0;
    const peSellCr = (sellPt && sellPt.pe_sell_cr != null) ? Number(sellPt.pe_sell_cr) : 0;
    const ceMarginCr = (sellPt && sellPt.ce_margin_cr != null) ? Number(sellPt.ce_margin_cr) : 0;
    const peMarginCr = (sellPt && sellPt.pe_margin_cr != null) ? Number(sellPt.pe_margin_cr) : 0;

    setElText('of-c-ce-buy', ceBuyCr.toFixed(2));
    setElText('of-c-ce-sell', ceSellCr.toFixed(2));
    setElText('of-c-pe-buy', peBuyCr.toFixed(2));
    setElText('of-c-pe-sell', peSellCr.toFixed(2));
    setElText('of-c-ce-margin', ceMarginCr.toFixed(1));
    setElText('of-c-pe-margin', peMarginCr.toFixed(1));

    // Candle Call Bar
    const cTotCe = ceBuyCr + ceSellCr;
    const cCeBuyPct = cTotCe > 0 ? ((ceBuyCr / cTotCe) * 100).toFixed(1) : 50;
    const cCeBarBuy = document.getElementById('of-c-ce-bar-buy');
    const cCeBarSell = document.getElementById('of-c-ce-bar-sell');
    if (cCeBarBuy && cCeBarSell) {
        cCeBarBuy.style.width = `${cCeBuyPct}%`;
        cCeBarSell.style.width = `${100 - cCeBuyPct}%`;
    }

    // Candle Put Bar
    const cTotPe = peBuyCr + peSellCr;
    const cPeBuyPct = cTotPe > 0 ? ((peBuyCr / cTotPe) * 100).toFixed(1) : 50;
    const cPeBarBuy = document.getElementById('of-c-pe-bar-buy');
    const cPeBarSell = document.getElementById('of-c-pe-bar-sell');
    if (cPeBarBuy && cPeBarSell) {
        cPeBarBuy.style.width = `${cPeBuyPct}%`;
        cPeBarSell.style.width = `${100 - cPeBuyPct}%`;
    }

    // Candle Net Directional Flow (Bullish Force = CE Buy + PE Sell vs Bearish Force = CE Sell + PE Buy)
    const cBullForce = ceBuyCr + peSellCr;
    const cBearForce = ceSellCr + peBuyCr;
    const cNetForce = cBullForce - cBearForce;
    const cNetBadge = document.getElementById('of-c-net-badge');
    if (cNetBadge) {
        const cSign = cNetForce >= 0 ? '+' : '';
        const cCol = cNetForce >= 0 ? '#00e676' : '#ff1744';
        const cTotF = cBullForce + cBearForce;
        const cBullP = cTotF > 0 ? Math.round((cBullForce / cTotF) * 100) : 50;
        cNetBadge.style.color = cCol;
        cNetBadge.textContent = `${cSign}₹${cNetForce.toFixed(2)} Cr (${cBullP}% Bullish)`;
    }
}

function updateBottomFuturesDashboard(timeSec) {
    if (!latestChartData) return;

    // 1. Futures Session Cumulative Context (Right Card)
    const fs = latestChartData.session_futures_orderflow;
    if (fs) {
        const buyCr = fs.buy_cr != null ? Number(fs.buy_cr) : 0;
        const sellCr = fs.sell_cr != null ? Number(fs.sell_cr) : 0;
        const netCr = fs.net_cr != null ? Number(fs.net_cr) : (buyCr - sellCr);
        const buyMarginCr = fs.buy_margin_cr != null ? Number(fs.buy_margin_cr).toFixed(1) : "0.0";
        const sellMarginCr = fs.sell_margin_cr != null ? Number(fs.sell_margin_cr).toFixed(1) : "0.0";
        const buyLots = fs.buy_lots != null ? Number(fs.buy_lots) : 0;
        const sellLots = fs.sell_lots != null ? Number(fs.sell_lots) : 0;
        const netLots = fs.net_delta_lots != null ? Number(fs.net_delta_lots) : (buyLots - sellLots);
        const oiLots = fs.oi_chg_lots != null ? Number(fs.oi_chg_lots) : 0;
        const bullPct = fs.bull_pct != null ? Number(fs.bull_pct) : 50;

        setElText('fut-s-buy-cr', buyCr.toFixed(2));
        setElText('fut-s-sell-cr', sellCr.toFixed(2));
        setElText('fut-s-buy-lots', Math.round(buyLots).toLocaleString());
        setElText('fut-s-sell-lots', Math.round(sellLots).toLocaleString());
        setElText('fut-s-buy-margin', buyMarginCr);
        setElText('fut-s-sell-margin', sellMarginCr);

        setSplitBarWidths('fut-s-bar-buy', 'fut-s-bar-sell', buyCr, sellCr);

        const netLotsEl = document.getElementById('fut-s-net-lots');
        if (netLotsEl) {
            netLotsEl.textContent = `${netLots >= 0 ? '+' : ''}${Math.round(netLots).toLocaleString()}L`;
            netLotsEl.style.color = netLots >= 0 ? '#00e676' : '#ff1744';
        }
        const oiLotsEl = document.getElementById('fut-s-oi-lots');
        if (oiLotsEl) {
            oiLotsEl.textContent = `${oiLots >= 0 ? '+' : ''}${Math.round(oiLots).toLocaleString()}L`;
            oiLotsEl.style.color = oiLots >= 0 ? '#00e5ff' : '#ff9100';
        }

        const fNetBadge = document.getElementById('fut-s-net-badge');
        if (fNetBadge) {
            const netSign = netCr >= 0 ? '+' : '';
            fNetBadge.style.color = netCr >= 0 ? '#00e676' : '#ff1744';
            fNetBadge.innerHTML = `${netSign}₹${netCr.toFixed(2)} Cr (<span style="color:#00e676;">${bullPct}% Bull</span> / <span style="color:#ff1744;">${(100 - bullPct).toFixed(1)}% Bear</span>)`;
        }

        setBiasBadge(document.getElementById('fut-s-bias-badge'), fs.bias_lbl, fs.bias_col);
    }

    // 2. Active / Hovered Candle Futures Breakdown (Left Card)
    const futCandles = latestChartData.fut_candles || [];
    if (!timeSec && futCandles.length > 0) {
        timeSec = futCandles[futCandles.length - 1].time;
    } else if (!timeSec && latestChartData.candles && latestChartData.candles.length > 0) {
        timeSec = latestChartData.candles[latestChartData.candles.length - 1].time;
    }
    if (!timeSec) return;

    const tNum = Number(timeSec);
    const item = chartDataByTime.get(tNum);
    const futCvdPt = (item && item.futCvdPt) ? item.futCvdPt : ((latestChartData.fut_cvd || []).find(d => d.time === tNum) || null);
    const futOiPt = (item && item.futOiPt) ? item.futOiPt : ((latestChartData.fut_oi || []).find(d => d.time === tNum) || null);

    const lastFutTime = futCandles.length > 0 ? futCandles[futCandles.length - 1].time : (latestChartData.candles && latestChartData.candles.length > 0 ? latestChartData.candles[latestChartData.candles.length - 1].time : 0);
    const isLiveBar = tNum === lastFutTime;

    const d = new Date(tNum * 1000);
    const hrs = String(d.getUTCHours()).padStart(2, '0');
    const mins = String(d.getUTCMinutes()).padStart(2, '0');
    const timeStr = `${hrs}:${mins}`;

    setElText('fut-candle-heading', isLiveBar ? 'Live Active Candle Futures Flow' : 'Hovered Candle Futures Flow');

    const timeBadgeEl = document.getElementById('fut-candle-time-badge');
    if (timeBadgeEl) {
        timeBadgeEl.textContent = isLiveBar ? `LIVE ${timeStr}` : timeStr;
        timeBadgeEl.style.borderColor = isLiveBar ? '#00e676' : '#00e5ff';
        timeBadgeEl.style.color = isLiveBar ? '#00e676' : '#00e5ff';
        timeBadgeEl.style.background = isLiveBar ? 'rgba(0, 230, 118, 0.12)' : 'rgba(0, 229, 255, 0.12)';
    }

    const cBuyCr = (futCvdPt && futCvdPt.buy_cr != null) ? Number(futCvdPt.buy_cr) : 0;
    const cSellCr = (futCvdPt && futCvdPt.sell_cr != null) ? Number(futCvdPt.sell_cr) : 0;
    const cBuyLots = (futCvdPt && futCvdPt.buy_lots != null) ? Number(futCvdPt.buy_lots) : 0;
    const cSellLots = (futCvdPt && futCvdPt.sell_lots != null) ? Number(futCvdPt.sell_lots) : 0;
    const cDeltaLots = (futCvdPt && futCvdPt.delta_lots != null) ? Number(futCvdPt.delta_lots) : (cBuyLots - cSellLots);
    const cBuyMarginCr = (futCvdPt && futCvdPt.buy_margin_cr != null) ? Number(futCvdPt.buy_margin_cr) : 0;
    const cSellMarginCr = (futCvdPt && futCvdPt.sell_margin_cr != null) ? Number(futCvdPt.sell_margin_cr) : 0;
    const cOiLots = (futOiPt && futOiPt.value != null) ? Number(futOiPt.value) : 0;

    setElText('fut-c-buy-cr', cBuyCr.toFixed(2));
    setElText('fut-c-sell-cr', cSellCr.toFixed(2));
    setElText('fut-c-buy-lots', Math.round(cBuyLots).toLocaleString());
    setElText('fut-c-sell-lots', Math.round(cSellLots).toLocaleString());
    setElText('fut-c-buy-margin', cBuyMarginCr.toFixed(1));
    setElText('fut-c-sell-margin', cSellMarginCr.toFixed(1));

    setSplitBarWidths('fut-c-bar-buy', 'fut-c-bar-sell', cBuyCr, cSellCr);

    const cDeltaEl = document.getElementById('fut-c-delta-lots');
    if (cDeltaEl) {
        cDeltaEl.textContent = `${cDeltaLots >= 0 ? '+' : ''}${Math.round(cDeltaLots).toLocaleString()}L`;
        cDeltaEl.style.color = cDeltaLots >= 0 ? '#00e676' : '#ff1744';
    }
    const cOiEl = document.getElementById('fut-c-oi-lots');
    if (cOiEl) {
        cOiEl.textContent = `${cOiLots >= 0 ? '+' : ''}${Math.round(cOiLots).toLocaleString()}L`;
        cOiEl.style.color = cOiLots >= 0 ? '#00e5ff' : '#ff9100';
    }

    const regimeLbl = (futCvdPt && futCvdPt.regime_lbl) ? futCvdPt.regime_lbl : '--';
    const regimeCol = (futCvdPt && futCvdPt.regime_col) ? futCvdPt.regime_col : '#ffd600';
    setBiasBadge(document.getElementById('fut-c-regime-badge'), regimeLbl, regimeCol);

    const cNetCr = cBuyCr - cSellCr;
    const cNetBadge = document.getElementById('fut-c-net-badge');
    if (cNetBadge) {
        const cSign = cNetCr >= 0 ? '+' : '';
        const cTot = cBuyCr + cSellCr;
        const cBullP = cTot > 0 ? Math.round((cBuyCr / cTot) * 100) : 50;
        cNetBadge.style.color = cNetCr >= 0 ? '#00e676' : '#ff1744';
        cNetBadge.textContent = `${cSign}₹${cNetCr.toFixed(2)} Cr (${cBullP}% Bullish)`;
    }
}

function setSplitBarWidths(leftId, rightId, leftVal, rightVal) {
    const leftEl = document.getElementById(leftId);
    const rightEl = document.getElementById(rightId);
    if (!leftEl || !rightEl) return;
    const tot = (Number(leftVal) || 0) + (Number(rightVal) || 0);
    const leftPct = tot > 0 ? ((Number(leftVal) / tot) * 100).toFixed(1) : 50;
    leftEl.style.width = `${leftPct}%`;
    rightEl.style.width = `${100 - leftPct}%`;
}

function setBiasBadge(el, lbl, col) {
    if (!el || !lbl) return;
    const color = col || '#ffd600';
    el.textContent = lbl;
    el.style.color = color;
    el.style.borderColor = color;
    el.style.background = color === '#00e676'
        ? 'rgba(0, 230, 118, 0.15)'
        : color === '#ff1744'
            ? 'rgba(255, 23, 68, 0.15)'
            : color === '#00e5ff'
                ? 'rgba(0, 229, 255, 0.15)'
                : color === '#ff9100'
                    ? 'rgba(255, 145, 0, 0.15)'
                    : 'rgba(255, 214, 0, 0.15)';
}

function setElText(id, text) {
    const el = document.getElementById(id);
    if (el) el.textContent = text;
}

// ================= STRIKE OI, BUY/SELL & GAMMA FLIP BOARD =================
let strikeOiMode = 'session'; // 'session' | 'interval' | 'compare'
let soiComparePreset = 'off'; // 'off' | 'open' | '30m' | '1h' | 'prev_close' | 'pinned'
let soiPinnedRefKey = null;
let lastRenderedStrikeFrame = null;
let lastRenderedCompareRefFrame = null;
let lastRenderedCompareInfo = null;
let strikeBarRegions = []; // Stores { idx, xLeft, xRight, strike } for canvas mouse hover

function _formatFrameTimeLabel(keyStr, refLatestKeyStr) {
    const d = new Date(Number(keyStr) * 1000);
    const dLatest = new Date(Number(refLatestKeyStr) * 1000);
    const hrs = String(d.getUTCHours()).padStart(2, '0');
    const mins = String(d.getUTCMinutes()).padStart(2, '0');
    const sameDay = d.getUTCFullYear() === dLatest.getUTCFullYear() &&
        d.getUTCMonth() === dLatest.getUTCMonth() &&
        d.getUTCDate() === dLatest.getUTCDate();
    const months = ['Jan', 'Feb', 'Mar', 'Apr', 'May', 'Jun', 'Jul', 'Aug', 'Sep', 'Oct', 'Nov', 'Dec'];
    const dateTag = sameDay ? '' : `${String(d.getUTCDate()).padStart(2, '0')} ${months[d.getUTCMonth()]} `;
    return `${dateTag}${hrs}:${mins}`;
}

function _sameUtcDate(k1, k2) {
    const d1 = new Date(Number(k1) * 1000);
    const d2 = new Date(Number(k2) * 1000);
    return d1.getUTCFullYear() === d2.getUTCFullYear() &&
        d1.getUTCMonth() === d2.getUTCMonth() &&
        d1.getUTCDate() === d2.getUTCDate();
}

function resolveCompareRefKey(keys, targetKey, frames) {
    if (!keys || keys.length === 0 || soiComparePreset === 'off') return null;
    if (soiComparePreset === 'pinned') {
        return (soiPinnedRefKey && frames[soiPinnedRefKey]) ? soiPinnedRefKey : null;
    }
    if (soiComparePreset === 'open') {
        return keys.find(k => _sameUtcDate(k, targetKey)) || keys[0];
    }
    if (soiComparePreset === 'prev_close') {
        const tNum = Number(targetKey);
        for (let i = keys.length - 1; i >= 0; i--) {
            if (Number(keys[i]) < tNum && !_sameUtcDate(keys[i], targetKey)) {
                return keys[i];
            }
        }
        return null;
    }
    if (soiComparePreset === '30m' || soiComparePreset === '1h') {
        const lookbackSec = soiComparePreset === '30m' ? 1800 : 3600;
        const wanted = Number(targetKey) - lookbackSec;
        let best = null;
        for (const k of keys) {
            if (!_sameUtcDate(k, targetKey)) continue;
            if (Number(k) <= wanted) best = k;
            else break;
        }
        return best || keys.find(k => _sameUtcDate(k, targetKey)) || null;
    }
    return null;
}

function setStrikeOiMode(mode) {
    strikeOiMode = (mode === 'interval' || mode === 'compare') ? mode : 'session';
    const btnSes = document.getElementById('soi-mode-session');
    const btnInt = document.getElementById('soi-mode-interval');
    if (btnSes && btnInt) {
        if (strikeOiMode === 'session') {
            btnSes.style.background = '#007bff';
            btnSes.style.color = '#fff';
            btnSes.style.borderColor = '#007bff';
            btnInt.style.background = '#1e293b';
            btnInt.style.color = '#cbd5e1';
            btnInt.style.borderColor = '#334155';
        } else if (strikeOiMode === 'interval') {
            btnInt.style.background = '#007bff';
            btnInt.style.color = '#fff';
            btnInt.style.borderColor = '#007bff';
            btnSes.style.background = '#1e293b';
            btnSes.style.color = '#cbd5e1';
            btnSes.style.borderColor = '#334155';
        } else {
            btnSes.style.background = '#1e293b';
            btnSes.style.color = '#cbd5e1';
            btnSes.style.borderColor = '#334155';
            btnInt.style.background = '#1e293b';
            btnInt.style.color = '#cbd5e1';
            btnInt.style.borderColor = '#334155';
        }
    }
    updateStrikeOiBoard(currentHoverTime);
}

function setStrikeOiComparePreset(preset) {
    soiComparePreset = preset || 'off';
    if (soiComparePreset === 'pinned' && !soiPinnedRefKey && latestChartData && latestChartData.strike_oi_frames) {
        const keys = Object.keys(latestChartData.strike_oi_frames);
        if (keys.length > 0) {
            const kCur = currentHoverTime ? String(Number(currentHoverTime)) : keys[keys.length - 1];
            soiPinnedRefKey = latestChartData.strike_oi_frames[kCur] ? kCur : keys[keys.length - 1];
        }
    }
    const sel = document.getElementById('soi-compare-preset');
    if (sel && sel.value !== soiComparePreset) sel.value = soiComparePreset;
    if (soiComparePreset === 'off') {
        if (strikeOiMode === 'compare') setStrikeOiMode('session');
        else updateStrikeOiBoard(currentHoverTime);
    } else {
        setStrikeOiMode('compare');
    }
}

function pinCurrentStrikeOiRef() {
    if (!latestChartData || !latestChartData.strike_oi_frames) return;
    const frames = latestChartData.strike_oi_frames;
    const keys = Object.keys(frames);
    if (keys.length === 0) return;
    const latestKey = keys[keys.length - 1];
    let pickKey = currentHoverTime ? String(Number(currentHoverTime)) : latestKey;
    if (!frames[pickKey]) pickKey = latestKey;
    soiPinnedRefKey = pickKey;
    setStrikeOiComparePreset('pinned');
}

function formatLotsShort(v) {
    const absV = Math.abs(v);
    const sign = v < 0 ? '-' : '';
    if (absV >= 1000000) return sign + (absV / 1000000).toFixed(2) + 'M';
    if (absV >= 100000) return sign + (absV / 100000).toFixed(2) + 'L';
    if (absV >= 1000) return sign + (absV / 1000).toFixed(1) + 'K';
    return String(Math.round(v));
}

function formatOiQty(v) {
    const absV = Math.abs(v);
    const sign = v < 0 ? '-' : '';
    if (absV >= 10000000) return sign + (absV / 10000000).toFixed(2) + ' Cr';
    if (absV >= 100000) return sign + (absV / 100000).toFixed(2) + ' L';
    if (absV >= 1000) return sign + (absV / 1000).toFixed(1) + ' K';
    return String(Math.round(v));
}

function getQuadTagColor(q) {
    if (q === 'LB') return '#00e676';
    if (q === 'SB') return '#ff1744';
    if (q === 'SC') return '#00e5ff';
    if (q === 'LU') return '#ff9100';
    return '#94a3b8';
}

function updateStrikeOiBoard(timeSec) {
    if (!latestChartData || !latestChartData.strike_oi_frames) return;
    const frames = latestChartData.strike_oi_frames;
    const keys = Object.keys(frames);
    if (keys.length === 0) return;

    const latestKey = keys[keys.length - 1];
    let targetKey = timeSec ? String(Number(timeSec)) : latestKey;
    let isLatest = false;
    if (!frames[targetKey]) {
        targetKey = latestKey;
    }
    if (targetKey === latestKey) isLatest = true;

    const frame = frames[targetKey];
    if (!frame || !frame.k || frame.k.length === 0) return;
    lastRenderedStrikeFrame = frame;

    // 1. Update Time Pill (include DD Mon when inspecting a previous session)
    const tStr = _formatFrameTimeLabel(targetKey, latestKey);
    const timeEl = document.getElementById('soi-time-badge');
    if (timeEl) {
        timeEl.textContent = isLatest ? `LIVE ${tStr}` : `HOVER ${tStr}`;
        timeEl.style.color = isLatest ? '#00e676' : '#00e5ff';
        timeEl.style.borderColor = isLatest ? '#00e676' : '#00e5ff';
        timeEl.style.background = isLatest ? 'rgba(0,230,118,0.12)' : 'rgba(0,229,255,0.12)';
    }

    // 1b. Resolve Snapshot Comparison (T1 -> T2)
    const refKey = resolveCompareRefKey(keys, targetKey, frames);
    const refFrame = (refKey && frames[refKey]) ? frames[refKey] : null;
    lastRenderedCompareRefFrame = refFrame;
    lastRenderedCompareInfo = null;

    const pinBtn = document.getElementById('soi-pin-ref-btn');
    if (pinBtn) {
        if (soiComparePreset === 'pinned' && refKey) {
            pinBtn.textContent = `📌 T1: ${_formatFrameTimeLabel(refKey, latestKey)}`;
            pinBtn.style.background = 'rgba(2, 132, 199, 0.25)';
            pinBtn.style.borderColor = '#38bdf8';
            pinBtn.style.color = '#38bdf8';
        } else {
            pinBtn.textContent = '📌 Pin T1';
            pinBtn.style.background = '#1e293b';
            pinBtn.style.borderColor = '#475569';
            pinBtn.style.color = '#ffd600';
        }
    }

    const cmpStrip = document.getElementById('soi-compare-strip');
    let cmpDiffByStrikeIdx = null;
    if (cmpStrip) {
        if (refFrame && soiComparePreset !== 'off') {
            cmpStrip.style.display = 'flex';
            const t1Lbl = _formatFrameTimeLabel(refKey, latestKey);
            setElText('soi-cmp-window', `${t1Lbl} → ${tStr}`);

            const spDiff = frame.sp - refFrame.sp;
            const spSign = spDiff >= 0 ? '+' : '';
            const sv1 = refFrame.sv || 0, sv2 = frame.sv || 0;
            let svHtml = '';
            if (sv1 > 0 && sv2 > 0) {
                const svPct = ((sv2 - sv1) / sv1) * 100;
                const svCol = svPct <= 0 ? '#00e5ff' : '#ff9100';
                svHtml = ` &bull; Straddle: ₹${sv1.toFixed(0)}→₹${sv2.toFixed(0)} (<span style="color:${svCol};">${svPct >= 0 ? '+' : ''}${svPct.toFixed(1)}%</span>)`;
            }
            const spotVolEl = document.getElementById('soi-cmp-spot-vol');
            if (spotVolEl) {
                const spCol = spDiff >= 0 ? '#00e676' : '#ff5252';
                spotVolEl.innerHTML = `Spot: <strong style="color:${spCol};">${spSign}${spDiff.toFixed(1)}</strong>${svHtml}`;
            }

            const cmpGexEl = document.getElementById('soi-cmp-gex');
            if (cmpGexEl) {
                const fl1 = refFrame.fl, fl2 = frame.fl;
                let flTxt = 'Flip: --';
                if (fl1 != null && fl2 != null) {
                    const df = fl2 - fl1;
                    flTxt = `Flip: ${Math.round(fl1)}→${Math.round(fl2)} (${df >= 0 ? '+' : ''}${Math.round(df)})`;
                } else if (fl2 != null) {
                    flTxt = `Flip: ${Math.round(fl2)}`;
                }
                const dg = (frame.gv || 0) - (refFrame.gv || 0);
                cmpGexEl.innerHTML = `${flTxt} &bull; GEX: <span style="color:${dg >= 0 ? '#00e5ff' : '#ff9100'};">${dg >= 0 ? '+' : ''}${formatLotsShort(dg)}</span>`;
            }

            const cmpWallsEl = document.getElementById('soi-cmp-walls');
            if (cmpWallsEl) {
                const pw1 = refFrame.pw, pw2 = frame.pw;
                const cw1 = refFrame.cw, cw2 = frame.cw;
                const dPw = (pw1 != null && pw2 != null) ? (pw2 - pw1) : 0;
                const dCw = (cw1 != null && cw2 != null) ? (cw2 - cw1) : 0;
                const pwStr = pw2 != null ? `🛡️PW ${pw1 ?? '--'}→${pw2}${dPw !== 0 ? ` (${dPw > 0 ? '▲+' : '▼'}${dPw})` : ' (Held)'}` : '🛡️PW --';
                const cwStr = cw2 != null ? `🧱CW ${cw1 ?? '--'}→${cw2}${dCw !== 0 ? ` (${dCw > 0 ? '▲+' : '▼'}${dCw})` : ' (Held)'}` : '🧱CW --';
                cmpWallsEl.innerHTML = `<span style="color:#00e676;">${pwStr}</span> &bull; <span style="color:#ff5252;">${cwStr}</span>`;
            }

            // Compute aligned per-strike diffs (only for strikes present in both T1 & T2!)
            const refIdxMap = new Map();
            refFrame.k.forEach((rk, ri) => refIdxMap.set(rk, ri));
            cmpDiffByStrikeIdx = frame.k.map((k, ci) => {
                const ri = refIdxMap.get(k);
                if (ri === undefined) return { valid: false, dPe: 0, dCe: 0, refPo: null, refCo: null };
                return {
                    valid: true,
                    dPe: frame.po[ci] - refFrame.po[ri],
                    dCe: frame.co[ci] - refFrame.co[ri],
                    refPo: refFrame.po[ri],
                    refCo: refFrame.co[ri],
                };
            });

            const totDPe = cmpDiffByStrikeIdx.reduce((a, b) => a + (b.valid ? b.dPe : 0), 0);
            const totDCe = cmpDiffByStrikeIdx.reduce((a, b) => a + (b.valid ? b.dCe : 0), 0);
            const cmpOiEl = document.getElementById('soi-cmp-oi');
            if (cmpOiEl) {
                cmpOiEl.innerHTML =
                    `<span style="color:${totDPe >= 0 ? '#00e676' : '#ff9100'};">PE Δ: ${totDPe >= 0 ? '+' : ''}${formatOiQty(totDPe)}</span> &bull; ` +
                    `<span style="color:${totDCe >= 0 ? '#ff5252' : '#00e5ff'};">CE Δ: ${totDCe >= 0 ? '+' : ''}${formatOiQty(totDCe)}</span>`;
            }
            lastRenderedCompareInfo = { t1Lbl, t2Lbl: tStr, diffs: cmpDiffByStrikeIdx };
        } else {
            cmpStrip.style.display = 'none';
        }
    }

    // 2. Telemetry Totals
    const totPe = frame.po.reduce((a, b) => a + b, 0);
    const totCe = frame.co.reduce((a, b) => a + b, 0);
    const chgPe = (strikeOiMode === 'interval' ? frame.pbd : frame.psd).reduce((a, b) => a + b, 0);
    const chgCe = (strikeOiMode === 'interval' ? frame.cbd : frame.csd).reduce((a, b) => a + b, 0);

    setElText('soi-tot-pe', formatOiQty(totPe));
    setElText('soi-tot-ce', formatOiQty(totCe));

    const chgPeEl = document.getElementById('soi-chg-pe');
    if (chgPeEl) {
        const s = chgPe >= 0 ? '+' : '';
        chgPeEl.textContent = `(${s}${formatOiQty(chgPe)})`;
        chgPeEl.style.color = chgPe >= 0 ? '#00e676' : '#ff9100';
    }
    const chgCeEl = document.getElementById('soi-chg-ce');
    if (chgCeEl) {
        const s = chgCe >= 0 ? '+' : '';
        chgCeEl.textContent = `(${s}${formatOiQty(chgCe)})`;
        chgCeEl.style.color = chgCe >= 0 ? '#ff5252' : '#00e5ff';
    }

    const pcr = totCe > 0 ? (totPe / totCe) : 1.0;
    const pcrEl = document.getElementById('soi-pcr-badge');
    if (pcrEl) {
        const pLbl = pcr >= 1.15 ? 'Bullish' : pcr <= 0.85 ? 'Bearish' : 'Neutral';
        const pCol = pcr >= 1.15 ? '#00e676' : pcr <= 0.85 ? '#ff1744' : '#ffd600';
        pcrEl.style.color = pCol;
        pcrEl.textContent = `${pcr.toFixed(2)} (${pLbl})`;
    }

    // 3. Above vs Below Spot Weight & Strongest Walls
    const wEl = document.getElementById('soi-weight-summary');
    if (wEl) {
        const abvTag = frame.ac >= 0 ? `<span style="color:#00e676;">▲+${formatOiQty(frame.ac)} Growing</span>` : `<span style="color:#ff9100;">▼${formatOiQty(frame.ac)} Draining</span>`;
        const belTag = frame.bc >= 0 ? `<span style="color:#00e676;">▲+${formatOiQty(frame.bc)} Growing</span>` : `<span style="color:#ff9100;">▼${formatOiQty(frame.bc)} Draining</span>`;
        wEl.innerHTML = `Above: <strong>${frame.ap}%</strong> (${abvTag}) &bull; Below: <strong>${frame.bp}%</strong> (${belTag})`;
    }

    let maxPeVal = -1, maxPeStrike = '--', maxPeChg = 0;
    let maxCeVal = -1, maxCeStrike = '--', maxCeChg = 0;
    for (let i = 0; i < frame.k.length; i++) {
        if (frame.k[i] <= frame.sp && frame.po[i] > maxPeVal) {
            maxPeVal = frame.po[i];
            maxPeStrike = frame.k[i];
            maxPeChg = frame.psd[i];
        }
        if (frame.k[i] >= frame.sp && frame.co[i] > maxCeVal) {
            maxCeVal = frame.co[i];
            maxCeStrike = frame.k[i];
            maxCeChg = frame.csd[i];
        }
    }
    const wallsEl = document.getElementById('soi-walls-summary');
    if (wallsEl) {
        const peState = maxPeChg >= 0 ? `Growing +${formatOiQty(maxPeChg)}` : `Draining ${formatOiQty(maxPeChg)}`;
        const ceState = maxCeChg >= 0 ? `Growing +${formatOiQty(maxCeChg)}` : `Draining ${formatOiQty(maxCeChg)}`;
        const gammaTag = (frame.pw != null && frame.cw != null)
            ? ` <span style="color:#94a3b8; font-size:10px;">| Γ-Walls: 🛡️${frame.pw} / 🧱${frame.cw}</span>`
            : '';
        wallsEl.innerHTML = `<span style="color:#00e676;">Sup ${maxPeStrike}PE</span> (${peState}) &bull; <span style="color:#ff5252;">Res ${maxCeStrike}CE</span> (${ceState})${gammaTag}`;
    }

    // 4. Gamma Flip & Regime (+ ATM Straddle / IV proxy)
    const gEl = document.getElementById('soi-gamma-summary');
    if (gEl) {
        const ivTag = frame.sv ? ` <span style="color:#94a3b8; font-size:10px;">(Straddle ₹${frame.sv.toFixed(0)})</span>` : '';
        if (frame.fl != null) {
            const diff = frame.sp - frame.fl;
            const diffSign = diff >= 0 ? '+' : '';
            const isPosGex = frame.gx >= 0;
            const gCol = isPosGex ? '#00e5ff' : '#ff9100';
            const regText = isPosGex ? 'Pos GEX (Absorbed / Grind)' : 'Neg GEX (Moves Extend / Run)';
            gEl.innerHTML = `<span style="color:#ffd600;">${frame.fl.toLocaleString()}</span> &bull; Spot ${diff >= 0 ? 'ABOVE' : 'BELOW'} (${diffSign}${diff.toFixed(0)}) &rarr; <span style="color:${gCol};">${regText}</span>${ivTag}`;
        } else {
            const isPosGex = frame.gx >= 0;
            gEl.innerHTML = `<span style="color:${isPosGex ? '#00e5ff' : '#ff9100'};">${isPosGex ? 'Pure Pos GEX (Absorbed / Grind)' : 'Pure Neg GEX (Moves Extend / Run)'}</span>${ivTag}`;
        }
    }

    // 5. Top Active Buying vs Selling Strikes (for selected mode: interval vs session)
    const cbArr = strikeOiMode === 'interval' ? frame.cb : frame.ccb;
    const csArr = strikeOiMode === 'interval' ? frame.cs : frame.ccs;
    const pbArr = strikeOiMode === 'interval' ? frame.pb : frame.pcb;
    const psArr = strikeOiMode === 'interval' ? frame.ps : frame.pcs;

    const findMax = (arr) => {
        let bestI = 0, bestV = -1;
        for (let i = 0; i < arr.length; i++) {
            if (arr[i] > bestV) { bestV = arr[i]; bestI = i; }
        }
        return { k: frame.k[bestI], v: bestV };
    };
    const topCb = findMax(cbArr), topCs = findMax(csArr), topPb = findMax(pbArr), topPs = findMax(psArr);
    const topFlowEl = document.getElementById('soi-top-flow');
    if (topFlowEl) {
        topFlowEl.innerHTML =
            `Top Buy: <span style="color:#00e676;">${topCb.k}CE (+${formatLotsShort(topCb.v)})</span>, ` +
            `<span style="color:#e040fb;">${topPb.k}PE (+${formatLotsShort(topPb.v)})</span> &bull; ` +
            `Top Sell: <span style="color:#ff1744;">${topCs.k}CE (-${formatLotsShort(topCs.v)})</span>, ` +
            `<span style="color:#00e5ff;">${topPs.k}PE (-${formatLotsShort(topPs.v)})</span>`;
    }

    // 6. Render Canvas Bars
    renderStrikeOiCanvas(frame, maxPeStrike, maxCeStrike);
}

function renderStrikeOiCanvas(frame, maxPeStrike, maxCeStrike) {
    const canvas = document.getElementById('strike-oi-canvas');
    if (!canvas) return;
    const dpr = window.devicePixelRatio || 1;
    const rect = canvas.getBoundingClientRect();
    const w = Math.max(300, Math.floor(rect.width));
    const h = Math.max(220, Math.floor(rect.height));

    if (canvas.width !== w * dpr || canvas.height !== h * dpr) {
        canvas.width = w * dpr;
        canvas.height = h * dpr;
    }
    const ctx = canvas.getContext('2d');
    ctx.setTransform(dpr, 0, 0, dpr, 0, 0);
    ctx.clearRect(0, 0, w, h);

    const padLeft = 48, padRight = 16, padTop = 28, padBottom = 30;
    const plotW = w - padLeft - padRight;
    const plotH = h - padTop - padBottom;
    const n = frame.k.length;
    if (n === 0) return;

    const slotW = plotW / n;
    const barW = Math.max(5, Math.min(20, slotW * 0.34));
    const gap = Math.max(2, barW * 0.2);

    strikeBarRegions = [];

    if (strikeOiMode === 'session') {
        // Determine Y max across Total OI & Opening OI (if negative change)
        let maxY = 10;
        for (let i = 0; i < n; i++) {
            const pTop = Math.max(frame.po[i], frame.po[i] - frame.psd[i]);
            const cTop = Math.max(frame.co[i], frame.co[i] - frame.csd[i]);
            if (pTop > maxY) maxY = pTop;
            if (cTop > maxY) maxY = cTop;
        }
        maxY *= 1.15;

        const yFor = (val) => padTop + plotH - (val / maxY) * plotH;

        // Horizontal gridlines & labels
        ctx.strokeStyle = '#1e293b';
        ctx.lineWidth = 1;
        ctx.fillStyle = '#64748b';
        ctx.font = '10px sans-serif';
        ctx.textAlign = 'right';
        for (let g = 0; g <= 4; g++) {
            const val = (maxY * g) / 4;
            const y = yFor(val);
            ctx.beginPath();
            ctx.setLineDash([3, 3]);
            ctx.moveTo(padLeft, y);
            ctx.lineTo(w - padRight, y);
            ctx.stroke();
            ctx.setLineDash([]);
            ctx.fillText(formatOiQty(val), padLeft - 6, y + 3);
        }

        // Helper for striped pattern fill
        const drawStriped = (x, y, bw, bh, color, spacing = 4) => {
            if (bh <= 0) return;
            ctx.save();
            ctx.beginPath();
            ctx.rect(x, y, bw, bh);
            ctx.clip();
            ctx.fillStyle = color === '#00e676' ? 'rgba(0, 230, 118, 0.22)' : 'rgba(255, 23, 68, 0.22)';
            ctx.fillRect(x, y, bw, bh);
            ctx.strokeStyle = color;
            ctx.lineWidth = 1.5;
            for (let yy = y - bw; yy < y + bh + bw; yy += spacing) {
                ctx.beginPath();
                ctx.moveTo(x, yy);
                ctx.lineTo(x + bw, yy + bw * 0.4);
                ctx.stroke();
            }
            ctx.restore();
        };

        for (let i = 0; i < n; i++) {
            const cx = padLeft + (i + 0.5) * slotW;
            const pxLeft = cx - gap / 2 - barW;
            const cxLeft = cx + gap / 2;
            strikeBarRegions.push({ idx: i, xLeft: padLeft + i * slotW, xRight: padLeft + (i + 1) * slotW, strike: frame.k[i] });

            // 1. Put Bar (Green)
            const pTot = frame.po[i];
            const pChg = frame.psd[i];
            const pOpen = Math.max(0, pTot - pChg);
            const pSolidTop = pChg >= 0 ? pOpen : pTot;
            const pSolidY = yFor(pSolidTop);
            const yZero = yFor(0);
            ctx.fillStyle = '#4ade80';
            ctx.fillRect(pxLeft, pSolidY, barW, Math.max(0, yZero - pSolidY));

            if (pChg >= 0 && pChg > 0) {
                const topY = yFor(pTot);
                drawStriped(pxLeft, topY, barW, pSolidY - topY, '#00e676');
            } else if (pChg < 0) {
                const openY = yFor(pOpen);
                drawStriped(pxLeft, openY, barW, pSolidY - openY, '#ff9100');
            }

            // 2. Call Bar (Red)
            const cTot = frame.co[i];
            const cChg = frame.csd[i];
            const cOpen = Math.max(0, cTot - cChg);
            const cSolidTop = cChg >= 0 ? cOpen : cTot;
            const cSolidY = yFor(cSolidTop);
            ctx.fillStyle = '#ff5252';
            ctx.fillRect(cxLeft, cSolidY, barW, Math.max(0, yZero - cSolidY));

            if (cChg >= 0 && cChg > 0) {
                const topY = yFor(cTot);
                drawStriped(cxLeft, topY, barW, cSolidY - topY, '#ff1744');
            } else if (cChg < 0) {
                const openY = yFor(cOpen);
                drawStriped(cxLeft, openY, barW, cSolidY - openY, '#00e5ff');
            }

            // 3. Action Pill Tags (LB / SB / SC / LU) above bars
            const drawQuadPill = (xCenter, barTopY, code) => {
                const qCol = getQuadTagColor(code);
                ctx.fillStyle = '#1e293b';
                ctx.strokeStyle = qCol;
                ctx.lineWidth = 1;
                const pw = 16, ph = 11;
                const py = Math.max(4, barTopY - ph - 2);
                ctx.fillRect(xCenter - pw / 2, py, pw, ph);
                ctx.strokeRect(xCenter - pw / 2, py, pw, ph);
                ctx.fillStyle = qCol;
                ctx.font = 'bold 8px sans-serif';
                ctx.textAlign = 'center';
                ctx.fillText(code, xCenter, py + 8.5);
            };
            const pBarHighest = yFor(Math.max(pTot, pOpen));
            const cBarHighest = yFor(Math.max(cTot, cOpen));
            drawQuadPill(pxLeft + barW / 2, pBarHighest, frame.psq[i]);
            drawQuadPill(cxLeft + barW / 2, cBarHighest, frame.csq[i]);

            // Strong Support / Resistance Callouts
            if (frame.k[i] === maxPeStrike) {
                ctx.fillStyle = 'rgba(0, 230, 118, 0.2)';
                ctx.fillRect(cx - 32, 3, 64, 13);
                ctx.fillStyle = '#00e676';
                ctx.font = 'bold 9px sans-serif';
                ctx.textAlign = 'center';
                ctx.fillText('Strong Support', cx, 12.5);
            }
            if (frame.k[i] === maxCeStrike) {
                ctx.fillStyle = 'rgba(255, 23, 68, 0.2)';
                ctx.fillRect(cx - 36, 3, 72, 13);
                ctx.fillStyle = '#ff5252';
                ctx.font = 'bold 9px sans-serif';
                ctx.textAlign = 'center';
                ctx.fillText('Strong Resist', cx, 12.5);
            }

            // X-axis strike label
            ctx.fillStyle = Math.abs(frame.k[i] - frame.sp) < 25 ? '#ffd600' : '#94a3b8';
            ctx.font = Math.abs(frame.k[i] - frame.sp) < 25 ? 'bold 10px sans-serif' : '10px sans-serif';
            ctx.textAlign = 'center';
            ctx.fillText(String(frame.k[i]), cx, h - 10);
        }
    } else if (strikeOiMode === 'compare' && lastRenderedCompareInfo && lastRenderedCompareInfo.diffs) {
        // COMPARISON MODE: Per-strike OI migration from T1 -> T2
        const diffs = lastRenderedCompareInfo.diffs;
        let maxAbs = 10;
        for (let i = 0; i < n; i++) {
            if (diffs[i].valid) {
                maxAbs = Math.max(maxAbs, Math.abs(diffs[i].dPe), Math.abs(diffs[i].dCe));
            }
        }
        maxAbs *= 1.25;
        const yZero = padTop + plotH / 2;
        const yFor = (val) => yZero - (val / maxAbs) * (plotH / 2);

        ctx.strokeStyle = '#334155';
        ctx.lineWidth = 1;
        ctx.beginPath();
        ctx.moveTo(padLeft, yZero);
        ctx.lineTo(w - padRight, yZero);
        ctx.stroke();

        ctx.fillStyle = '#64748b';
        ctx.font = '10px sans-serif';
        ctx.textAlign = 'right';
        [maxAbs, maxAbs / 2, 0, -maxAbs / 2, -maxAbs].forEach(v => {
            const y = yFor(v);
            ctx.fillText(formatOiQty(v), padLeft - 6, y + 3);
        });

        for (let i = 0; i < n; i++) {
            const cx = padLeft + (i + 0.5) * slotW;
            const pxLeft = cx - gap / 2 - barW;
            const cxLeft = cx + gap / 2;
            strikeBarRegions.push({ idx: i, xLeft: padLeft + i * slotW, xRight: padLeft + (i + 1) * slotW, strike: frame.k[i] });

            if (diffs[i].valid) {
                const pVal = diffs[i].dPe;
                const py = yFor(pVal);
                ctx.fillStyle = pVal >= 0 ? '#00e676' : 'rgba(255, 145, 0, 0.78)';
                ctx.fillRect(pxLeft, Math.min(py, yZero), barW, Math.max(1, Math.abs(py - yZero)));

                const cVal = diffs[i].dCe;
                const cy = yFor(cVal);
                ctx.fillStyle = cVal >= 0 ? '#ff1744' : 'rgba(0, 229, 255, 0.78)';
                ctx.fillRect(cxLeft, Math.min(cy, yZero), barW, Math.max(1, Math.abs(cy - yZero)));
            }

            if (frame.pw != null && frame.k[i] === frame.pw) {
                ctx.fillStyle = 'rgba(0, 230, 118, 0.22)';
                ctx.fillRect(cx - 26, 3, 52, 13);
                ctx.fillStyle = '#00e676';
                ctx.font = 'bold 9px sans-serif';
                ctx.textAlign = 'center';
                ctx.fillText('🛡️ Put Γ', cx, 12.5);
            }
            if (frame.cw != null && frame.k[i] === frame.cw) {
                ctx.fillStyle = 'rgba(255, 23, 68, 0.22)';
                ctx.fillRect(cx - 28, 3, 56, 13);
                ctx.fillStyle = '#ff5252';
                ctx.font = 'bold 9px sans-serif';
                ctx.textAlign = 'center';
                ctx.fillText('🧱 Call Γ', cx, 12.5);
            }

            ctx.fillStyle = Math.abs(frame.k[i] - frame.sp) < 25 ? '#ffd600' : '#94a3b8';
            ctx.font = Math.abs(frame.k[i] - frame.sp) < 25 ? 'bold 10px sans-serif' : '10px sans-serif';
            ctx.textAlign = 'center';
            ctx.fillText(String(frame.k[i]), cx, h - 10);
        }
    } else {
        // INTERVAL MODE: Centered bidirectional bar OI Delta + Buying/Selling indicators
        let maxAbs = 10;
        for (let i = 0; i < n; i++) {
            maxAbs = Math.max(maxAbs, Math.abs(frame.pbd[i]), Math.abs(frame.cbd[i]));
        }
        maxAbs *= 1.25;
        const yZero = padTop + plotH / 2;
        const yFor = (val) => yZero - (val / maxAbs) * (plotH / 2);

        // Zero line & grid
        ctx.strokeStyle = '#334155';
        ctx.lineWidth = 1;
        ctx.beginPath();
        ctx.moveTo(padLeft, yZero);
        ctx.lineTo(w - padRight, yZero);
        ctx.stroke();

        ctx.fillStyle = '#64748b';
        ctx.font = '10px sans-serif';
        ctx.textAlign = 'right';
        [maxAbs, maxAbs / 2, 0, -maxAbs / 2, -maxAbs].forEach(v => {
            const y = yFor(v);
            ctx.fillText(formatOiQty(v), padLeft - 6, y + 3);
        });

        for (let i = 0; i < n; i++) {
            const cx = padLeft + (i + 0.5) * slotW;
            const pxLeft = cx - gap / 2 - barW;
            const cxLeft = cx + gap / 2;
            strikeBarRegions.push({ idx: i, xLeft: padLeft + i * slotW, xRight: padLeft + (i + 1) * slotW, strike: frame.k[i] });

            const pVal = frame.pbd[i];
            const py = yFor(pVal);
            ctx.fillStyle = pVal >= 0 ? '#00e676' : 'rgba(255, 145, 0, 0.7)';
            ctx.fillRect(pxLeft, Math.min(py, yZero), barW, Math.max(1, Math.abs(py - yZero)));

            const cVal = frame.cbd[i];
            const cy = yFor(cVal);
            ctx.fillStyle = cVal >= 0 ? '#ff1744' : 'rgba(0, 229, 255, 0.7)';
            ctx.fillRect(cxLeft, Math.min(cy, yZero), barW, Math.max(1, Math.abs(cy - yZero)));

            // Small Buy/Sell action badge above/below zero
            const drawCode = (xCenter, yPos, isPos, code) => {
                const qCol = getQuadTagColor(code);
                ctx.fillStyle = qCol;
                ctx.font = 'bold 8px sans-serif';
                ctx.textAlign = 'center';
                ctx.fillText(code, xCenter, isPos ? Math.max(12, yPos - 4) : Math.min(h - 24, yPos + 10));
            };
            drawCode(pxLeft + barW / 2, py, pVal >= 0, frame.pq[i]);
            drawCode(cxLeft + barW / 2, cy, cVal >= 0, frame.cq[i]);

            ctx.fillStyle = Math.abs(frame.k[i] - frame.sp) < 25 ? '#ffd600' : '#94a3b8';
            ctx.font = Math.abs(frame.k[i] - frame.sp) < 25 ? 'bold 10px sans-serif' : '10px sans-serif';
            ctx.textAlign = 'center';
            ctx.fillText(String(frame.k[i]), cx, h - 10);
        }
    }

    // Helper: map arbitrary spot/flip price to canvas X coordinate
    const xForPrice = (priceVal) => {
        if (priceVal <= frame.k[0]) return padLeft + 0.5 * slotW;
        if (priceVal >= frame.k[n - 1]) return padLeft + (n - 0.5) * slotW;
        for (let i = 0; i < n - 1; i++) {
            if (priceVal >= frame.k[i] && priceVal <= frame.k[i + 1]) {
                const frac = (priceVal - frame.k[i]) / (frame.k[i + 1] - frame.k[i]);
                return padLeft + (i + 0.5 + frac) * slotW;
            }
        }
        return padLeft + plotW / 2;
    };

    // Draw Gamma Flip Vertical Line (Cyan Dashed)
    if (frame.fl != null) {
        const fx = xForPrice(frame.fl);
        ctx.save();
        ctx.strokeStyle = '#00e5ff';
        ctx.lineWidth = 1.5;
        ctx.setLineDash([4, 4]);
        ctx.beginPath();
        ctx.moveTo(fx, padTop - 6);
        ctx.lineTo(fx, h - padBottom);
        ctx.stroke();
        ctx.setLineDash([]);
        ctx.fillStyle = '#0f172a';
        ctx.strokeStyle = '#00e5ff';
        ctx.fillRect(fx - 34, h - padBottom - 16, 68, 14);
        ctx.strokeRect(fx - 34, h - padBottom - 16, 68, 14);
        ctx.fillStyle = '#00e5ff';
        ctx.font = 'bold 9px sans-serif';
        ctx.textAlign = 'center';
        ctx.fillText(`⚡FLIP ${Math.round(frame.fl)}`, fx, h - padBottom - 6);
        ctx.restore();
    }

    // Draw Spot Price Vertical Line (White / Gold)
    const sx = xForPrice(frame.sp);
    ctx.save();
    ctx.strokeStyle = '#f8fafc';
    ctx.lineWidth = 1.5;
    ctx.beginPath();
    ctx.moveTo(sx, 18);
    ctx.lineTo(sx, h - padBottom);
    ctx.stroke();
    ctx.fillStyle = '#f8fafc';
    ctx.fillRect(sx - 35, 16, 70, 14);
    ctx.fillStyle = '#0f172a';
    ctx.font = 'bold 9px sans-serif';
    ctx.textAlign = 'center';
    ctx.fillText(`SPOT ${frame.sp.toFixed(0)}`, sx, 26);
    ctx.restore();
}

function initStrikeOiCanvasEvents() {
    const canvas = document.getElementById('strike-oi-canvas');
    const tooltip = document.getElementById('strike-oi-tooltip');
    if (!canvas || !tooltip) return;

    canvas.addEventListener('mousemove', (e) => {
        if (!lastRenderedStrikeFrame || !strikeBarRegions.length) return;
        const rect = canvas.getBoundingClientRect();
        const x = e.clientX - rect.left;
        const hit = strikeBarRegions.find(r => x >= r.xLeft && x <= r.xRight);
        if (!hit) {
            tooltip.style.display = 'none';
            return;
        }
        const i = hit.idx;
        const f = lastRenderedStrikeFrame;
        const ceNet = f.cb[i] - f.cs[i];
        const peNet = f.pb[i] - f.ps[i];
        const ceSesNet = f.ccb[i] - f.ccs[i];
        const peSesNet = f.pcb[i] - f.pcs[i];

        const qCe = strikeOiMode === 'interval' ? f.cq[i] : f.csq[i];
        const qPe = strikeOiMode === 'interval' ? f.pq[i] : f.psq[i];
        let cmpLineCe = '';
        let cmpLinePe = '';
        if (lastRenderedCompareInfo && lastRenderedCompareInfo.diffs && lastRenderedCompareInfo.diffs[i] && lastRenderedCompareInfo.diffs[i].valid) {
            const dObj = lastRenderedCompareInfo.diffs[i];
            cmpLineCe = `<div style="color:#38bdf8; font-size:10px;">Compare (${lastRenderedCompareInfo.t1Lbl}→${lastRenderedCompareInfo.t2Lbl}): ${formatOiQty(dObj.refCo)} → ${formatOiQty(f.co[i])} (${dObj.dCe >= 0 ? '+' : ''}${formatOiQty(dObj.dCe)})</div>`;
            cmpLinePe = `<div style="color:#38bdf8; font-size:10px;">Compare (${lastRenderedCompareInfo.t1Lbl}→${lastRenderedCompareInfo.t2Lbl}): ${formatOiQty(dObj.refPo)} → ${formatOiQty(f.po[i])} (${dObj.dPe >= 0 ? '+' : ''}${formatOiQty(dObj.dPe)})</div>`;
        }

        tooltip.innerHTML = `
            <div style="font-weight:bold; color:#ffd600; border-bottom:1px solid #334155; padding-bottom:4px; margin-bottom:5px; display:flex; justify-content:space-between;">
                <span>Strike ${f.k[i]}${f.k[i] === f.cw ? ' 🧱Call Γ' : ''}${f.k[i] === f.pw ? ' 🛡️Put Γ' : ''}</span>
                <span style="color:#94a3b8; font-size:10px;">Spot: ${f.sp}</span>
            </div>
            <div style="margin-bottom:5px;">
                <div style="color:#ff5252; font-weight:bold;">CALL (${f.k[i]}CE) <span style="color:${getQuadTagColor(qCe)};">[${qCe}]</span></div>
                <div>Total OI: <strong>${formatOiQty(f.co[i])}</strong> &bull; Bar Δ: <strong>${f.cbd[i] >= 0 ? '+' : ''}${formatOiQty(f.cbd[i])}</strong> &bull; Ses Δ: <strong>${f.csd[i] >= 0 ? '+' : ''}${formatOiQty(f.csd[i])}</strong></div>
                ${cmpLineCe}
                <div>Bar Flow (Lots): <span style="color:#00e676;">Buy ${formatLotsShort(f.cb[i])}</span> / <span style="color:#ff1744;">Sell ${formatLotsShort(f.cs[i])}</span> (Net: ${ceNet >= 0 ? '+' : ''}${formatLotsShort(ceNet)})</div>
                <div style="color:#94a3b8; font-size:10px;">Day Flow (Lots): Buy ${formatLotsShort(f.ccb[i])} / Sell ${formatLotsShort(f.ccs[i])} (Net: ${ceSesNet >= 0 ? '+' : ''}${formatLotsShort(ceSesNet)})</div>
            </div>
            <div>
                <div style="color:#00e676; font-weight:bold;">PUT (${f.k[i]}PE) <span style="color:${getQuadTagColor(qPe)};">[${qPe}]</span></div>
                <div>Total OI: <strong>${formatOiQty(f.po[i])}</strong> &bull; Bar Δ: <strong>${f.pbd[i] >= 0 ? '+' : ''}${formatOiQty(f.pbd[i])}</strong> &bull; Ses Δ: <strong>${f.psd[i] >= 0 ? '+' : ''}${formatOiQty(f.psd[i])}</strong></div>
                ${cmpLinePe}
                <div>Bar Flow (Lots): <span style="color:#e040fb;">Buy ${formatLotsShort(f.pb[i])}</span> / <span style="color:#00e5ff;">Sell ${formatLotsShort(f.ps[i])}</span> (Net: ${peNet >= 0 ? '+' : ''}${formatLotsShort(peNet)})</div>
                <div style="color:#94a3b8; font-size:10px;">Day Flow (Lots): Buy ${formatLotsShort(f.pcb[i])} / Sell ${formatLotsShort(f.pcs[i])} (Net: ${peSesNet >= 0 ? '+' : ''}${formatLotsShort(peSesNet)})</div>
            </div>
        `;
        tooltip.style.display = 'block';
        const tipW = tooltip.offsetWidth || 250;
        const leftPos = (x + 15 + tipW > rect.width) ? Math.max(4, x - tipW - 12) : (x + 15);
        tooltip.style.left = `${leftPos}px`;
        tooltip.style.top = '14px';
    });

    canvas.addEventListener('mouseleave', () => {
        tooltip.style.display = 'none';
    });
}

async function fetchTvChart(indexName, timeframe) {
    try {
        const url = `/api/tv/chart/${indexName}/spot/${timeframe}`;
        const response = await fetch(url, { cache: 'no-store' });
        return await response.json();
    } catch (e) {
        return null;
    }
}

let activePriceLines = [];
let shadedDivs = [];

let smcLegendState = {
    '4H': true,
    '1H': true,
    '15M': true,
    '5M': true
};

const tfColors = {
    '4H': '#ab47bc',
    '1H': '#26c6da',
    '15M': '#9ccc65',
    '5M': '#4caf50'
};

function renderSmcLegend() {
    let legend = document.getElementById('smc-legend');
    if (!legend) {
        legend = document.createElement('div');
        legend.id = 'smc-legend';
        legend.style.position = 'absolute';
        legend.style.top = '10px';
        legend.style.left = '10px';
        legend.style.zIndex = '100';
        legend.style.display = 'flex';
        legend.style.flexDirection = 'column';
        legend.style.gap = '4px';
        legend.style.padding = '8px 10px';
        legend.style.background = 'rgba(20, 20, 20, 0.85)';
        legend.style.border = '1px solid #333';
        legend.style.borderRadius = '4px';
        legend.style.fontSize = '12px';
        legend.style.color = '#ccc';
        document.getElementById('tv-spot').style.position = 'relative';
        document.getElementById('tv-spot').appendChild(legend);
    }

    legend.innerHTML = '<strong style="color:#00e676; margin-bottom:4px; font-size:11px;">SMC Levels (10D)</strong>';
    Object.keys(smcLegendState).forEach(tf => {
        const item = document.createElement('div');
        item.style.cursor = 'pointer';
        item.style.display = 'flex';
        item.style.alignItems = 'center';
        item.style.gap = '6px';

        const color = tfColors[tf] || '#007bff';
        const box = document.createElement('div');
        box.style.width = '12px';
        box.style.height = '12px';
        box.style.borderRadius = '2px';
        box.style.background = smcLegendState[tf] ? color : 'transparent';
        box.style.border = `1px solid ${color}`;

        item.appendChild(box);
        const span = document.createElement('span');
        span.innerText = `${tf} OB & FVG`;
        span.style.color = smcLegendState[tf] ? '#fff' : '#666';
        span.style.fontWeight = smcLegendState[tf] ? 'bold' : 'normal';
        item.appendChild(span);

        item.onclick = async () => {
            smcLegendState[tf] = !smcLegendState[tf];
            await renderTvCharts(true);
        };
        legend.appendChild(item);
    });
}

function getPriceCoord(price, chartH) {
    if (price == null || !seriesCandle) return null;
    let y = seriesCandle.priceToCoordinate(price);
    if (y !== null && !isNaN(y)) return y;

    const pTop = seriesCandle.coordinateToPrice(0);
    const pBottom = seriesCandle.coordinateToPrice(chartH);
    if (pTop !== null && pBottom !== null && pTop !== pBottom) {
        return ((pTop - price) / (pTop - pBottom)) * chartH;
    }
    return null;
}

function getPriceCoordFut(price, chartH) {
    if (price == null || !seriesFutCandle) return null;
    let y = seriesFutCandle.priceToCoordinate(price);
    if (y !== null && !isNaN(y)) return y;

    const pTop = seriesFutCandle.coordinateToPrice(0);
    const pBottom = seriesFutCandle.coordinateToPrice(chartH);
    if (pTop !== null && pBottom !== null && pTop !== pBottom) {
        return ((pTop - price) / (pTop - pBottom)) * chartH;
    }
    return null;
}

let spotTradeBoxes = [];
let futTradeBoxes = [];
let onlyTradesMode = false;
const GEX_OVERLAY_STORAGE_KEY = 'orderflow_show_gex_v1';
let showGexOverlay = true;
try {
    const savedGex = localStorage.getItem(GEX_OVERLAY_STORAGE_KEY);
    if (savedGex === '0' || savedGex === 'false') showGexOverlay = false;
} catch (e) { }

function applyGexOverlayState() {
    if (chartSpot) {
        chartSpot.priceScale('right').applyOptions({
            scaleMargins: { top: 0.05, bottom: showGexOverlay ? 0.17 : 0.06 }
        });
    }
    if (seriesGammaFlip) seriesGammaFlip.applyOptions({ visible: showGexOverlay });
    if (seriesGexHist) seriesGexHist.applyOptions({ visible: showGexOverlay });
    if (seriesCallWall) seriesCallWall.applyOptions({ visible: showGexOverlay });
    if (seriesPutWall) seriesPutWall.applyOptions({ visible: showGexOverlay });
    const btn = document.getElementById('btn-spot-gex-flip');
    if (btn) {
        if (showGexOverlay) {
            btn.innerText = '⚡ GEX/Walls: ON';
            btn.classList.add('active');
            btn.style.color = '#00e5ff';
            btn.style.borderColor = '#00e5ff';
            btn.style.background = 'rgba(0, 229, 255, 0.15)';
        } else {
            btn.innerText = '⚡ GEX/Walls: OFF';
            btn.classList.remove('active');
            btn.style.color = '#888';
            btn.style.borderColor = '#444';
            btn.style.background = 'transparent';
        }
    }
}

function toggleGexOverlay() {
    showGexOverlay = !showGexOverlay;
    try { localStorage.setItem(GEX_OVERLAY_STORAGE_KEY, showGexOverlay ? '1' : '0'); } catch (e) { }
    applyGexOverlayState();
    if (typeof syncShadedBoxes === 'function') syncShadedBoxes();
    updateInspectorBanners(currentHoverTime);
}

const VWAP_OVERLAY_STORAGE_KEY = 'orderflow_show_vwap_v1';
let showVwapOverlay = true;
try {
    const savedVwap = localStorage.getItem(VWAP_OVERLAY_STORAGE_KEY);
    if (savedVwap === '0' || savedVwap === 'false') showVwapOverlay = false;
} catch (e) { }

function applyVwapOverlayState() {
    if (seriesSpotVwap) seriesSpotVwap.applyOptions({ visible: showVwapOverlay });
    if (seriesFutVwap) seriesFutVwap.applyOptions({ visible: showVwapOverlay });
    ['btn-spot-vwap', 'btn-fut-vwap'].forEach(id => {
        const btn = document.getElementById(id);
        if (!btn) return;
        if (showVwapOverlay) {
            btn.innerText = '📈 VWAP: ON';
            btn.classList.add('active');
            btn.style.color = '#f8fafc';
            btn.style.borderColor = '#94a3b8';
            btn.style.background = 'rgba(248, 250, 252, 0.14)';
        } else {
            btn.innerText = '📈 VWAP: OFF';
            btn.classList.remove('active');
            btn.style.color = '#888';
            btn.style.borderColor = '#444';
            btn.style.background = 'transparent';
        }
    });
}

function toggleVwapOverlay() {
    showVwapOverlay = !showVwapOverlay;
    try { localStorage.setItem(VWAP_OVERLAY_STORAGE_KEY, showVwapOverlay ? '1' : '0'); } catch (e) { }
    applyVwapOverlayState();
    updateInspectorBanners(currentHoverTime);
}

let showProfileLines = true;

function toggleProfileLines() {
    showProfileLines = !showProfileLines;
    updateTradesOnlyButtons();
    if (lastChartData) {
        renderChart(lastChartData);
    }
}
const toggleTradesOnly = toggleProfileLines;

function updateTradesOnlyButtons() {
    const btns = ['btn-top-trades-only', 'btn-spot-trades-only', 'btn-fut-trades-only'];
    btns.forEach(id => {
        const btn = document.getElementById(id);
        if (!btn) return;
        if (showProfileLines) {
            btn.innerText = '📊 Profiles: ON';
            btn.classList.add('active');
            btn.style.color = '#ffd700';
            btn.style.borderColor = '#ffd700';
            btn.style.background = 'rgba(255, 215, 0, 0.18)';
        } else {
            btn.innerText = '📊 Profiles: OFF';
            btn.classList.remove('active');
            btn.style.color = '#888';
            btn.style.borderColor = '#444';
            btn.style.background = 'transparent';
        }
    });
}

function createTradeBoxElement(container, tr, isFut = false) {
    const entryP = isFut ? (tr.entry_fut || tr.entry_spot) : tr.entry_spot;
    const initialSlP = isFut ? (tr.initial_sl_fut || tr.stop_loss_fut || (tr.type === 'LONG' ? entryP - 25 : entryP + 25)) : (tr.initial_sl_spot || tr.stop_loss_spot || (tr.type === 'LONG' ? entryP - 25 : entryP + 25));
    const targetP = isFut ? (tr.target_fut || tr.exit_fut || (tr.type === 'LONG' ? entryP + 35 : entryP - 35)) : (tr.target_spot || tr.exit_spot || (tr.type === 'LONG' ? entryP + 35 : entryP - 35));
    const pnl = isFut ? tr.pnl_fut : tr.pnl_spot;
    const isWin = pnl !== undefined ? pnl > 0 : true;
    const isLong = (tr.type === 'LONG');
    const pnlSign = isWin ? '+' : '';
    const pnlTxt = pnl !== undefined ? `${pnlSign}${pnl.toFixed(1)} pts` : '';
    const noteTxt = tr.note ? ` [${tr.note}]` : '';

    let eSnap = isFut ? (tr.fut_entry_snap || tr.entry_snap) : tr.entry_snap;
    if (!eSnap && tr.entry_ts) eSnap = tr.entry_ts;
    if (!eSnap && tr.entry_time) eSnap = Math.floor(new Date(tr.entry_time).getTime() / 1000);

    let xSnap = isFut ? (tr.fut_exit_snap || tr.exit_snap) : tr.exit_snap;
    if (!xSnap && tr.exit_ts) xSnap = tr.exit_ts;
    if (!xSnap && tr.exit_time) xSnap = Math.floor(new Date(tr.exit_time).getTime() / 1000);

    const boxContainer = document.createElement('div');
    boxContainer.className = 'trade-box-container';
    boxContainer.style.position = 'absolute';
    boxContainer.style.pointerEvents = 'none';
    boxContainer.style.zIndex = '8';
    boxContainer.style.boxSizing = 'border-box';
    boxContainer.title = `${tr.type} (${isFut ? 'FUT' : 'SPOT'}) | Entry: ${entryP.toFixed(1)} | SL: ${initialSlP.toFixed(1)} | Target/Exit: ${targetP.toFixed(1)} | PnL: ${pnlTxt}${noteTxt}`;

    // Target Box (Green Transparent)
    const targetDiv = document.createElement('div');
    targetDiv.style.position = 'absolute';
    targetDiv.style.left = '0';
    targetDiv.style.right = '0';
    targetDiv.style.backgroundColor = 'rgba(0, 230, 118, 0.18)'; // Green transparent
    targetDiv.style.border = '1px dashed rgba(0, 230, 118, 0.65)';
    targetDiv.style.borderLeft = '3px solid #00e676';
    targetDiv.style.borderRadius = '2px';
    targetDiv.style.boxSizing = 'border-box';
    targetDiv.style.overflow = 'hidden';
    targetDiv.style.pointerEvents = 'auto';
    targetDiv.style.display = 'flex';
    targetDiv.style.alignItems = isLong ? 'flex-start' : 'flex-end';
    targetDiv.style.padding = '1px 3px';

    const targetBadge = document.createElement('span');
    targetBadge.style.fontSize = '9px';
    targetBadge.style.fontWeight = 'bold';
    targetBadge.style.color = '#00e676';
    targetBadge.style.backgroundColor = 'rgba(10, 25, 15, 0.85)';
    targetBadge.style.padding = '0 3px';
    targetBadge.style.borderRadius = '2px';
    targetBadge.style.whiteSpace = 'nowrap';
    const targetDelta = Math.abs(targetP - entryP).toFixed(1);
    targetBadge.innerText = (tr.exit_spot !== undefined && isWin) ? `🎯 Exit +${targetDelta}` : `🎯 Tgt +${targetDelta}`;
    targetDiv.appendChild(targetBadge);
    boxContainer.appendChild(targetDiv);

    // Stop Loss Box (Red Transparent)
    const slDiv = document.createElement('div');
    slDiv.style.position = 'absolute';
    slDiv.style.left = '0';
    slDiv.style.right = '0';
    slDiv.style.backgroundColor = 'rgba(255, 23, 68, 0.18)'; // Red transparent
    slDiv.style.border = '1px dashed rgba(255, 23, 68, 0.65)';
    slDiv.style.borderLeft = '3px solid #ff1744';
    slDiv.style.borderRadius = '2px';
    slDiv.style.boxSizing = 'border-box';
    slDiv.style.overflow = 'hidden';
    slDiv.style.pointerEvents = 'auto';
    slDiv.style.display = 'flex';
    slDiv.style.alignItems = isLong ? 'flex-end' : 'flex-start';
    slDiv.style.padding = '1px 3px';

    const slBadge = document.createElement('span');
    slBadge.style.fontSize = '9px';
    slBadge.style.fontWeight = 'bold';
    slBadge.style.color = '#ff5252';
    slBadge.style.backgroundColor = 'rgba(25, 10, 12, 0.85)';
    slBadge.style.padding = '0 3px';
    slBadge.style.borderRadius = '2px';
    slBadge.style.whiteSpace = 'nowrap';
    const slDelta = Math.abs(entryP - initialSlP).toFixed(1);
    slBadge.innerText = `🛑 SL -${slDelta}`;
    slDiv.appendChild(slBadge);
    boxContainer.appendChild(slDiv);

    // Entry dividing line
    const entryLine = document.createElement('div');
    entryLine.style.position = 'absolute';
    entryLine.style.left = '0';
    entryLine.style.right = '0';
    entryLine.style.height = '1px';
    entryLine.style.backgroundColor = '#00e5ff';
    entryLine.style.boxShadow = '0 0 3px #00e5ff';
    entryLine.style.pointerEvents = 'none';
    boxContainer.appendChild(entryLine);

    container.appendChild(boxContainer);

    return {
        element: boxContainer,
        targetEl: targetDiv,
        slEl: slDiv,
        entryLineEl: entryLine,
        entryPrice: entryP,
        slPrice: initialSlP,
        targetPrice: targetP,
        entrySnap: eSnap,
        exitSnap: xSnap,
        isLong,
        isWin,
        pnl,
        note: tr.note
    };
}

function syncTradeBoxes() {
    const spotEl = document.getElementById('tv-spot');
    if (!spotEl || !seriesCandle || !chartSpot || !chartSpot.timeScale) return;
    const chartH = spotEl.clientHeight;
    const chartW = spotEl.clientWidth;
    const timeScale = chartSpot.timeScale();

    spotTradeBoxes.forEach(tb => {
        if (!onlyTradesMode) {
            tb.element.style.display = 'none';
            return;
        }

        const x1 = tb.entrySnap ? timeScale.timeToCoordinate(tb.entrySnap) : null;
        let x2 = tb.exitSnap ? timeScale.timeToCoordinate(tb.exitSnap) : null;

        if (x2 === null && x1 !== null) {
            x2 = chartW - 65;
        }

        if (x1 === null && x2 === null) {
            tb.element.style.display = 'none';
            return;
        }

        const leftCoord = x1 !== null ? x1 : 0;
        const rightCoord = x2 !== null ? x2 : chartW - 65;
        const boxLeft = Math.min(leftCoord, rightCoord);
        const boxWidth = Math.max(Math.abs(rightCoord - leftCoord), 16);

        if (boxLeft + boxWidth < -40 || boxLeft > chartW + 40) {
            tb.element.style.display = 'none';
            return;
        }

        const yEntry = getPriceCoord(tb.entryPrice, chartH);
        const ySL = getPriceCoord(tb.slPrice, chartH);
        const yTarget = getPriceCoord(tb.targetPrice, chartH);

        if (yEntry === null || ySL === null || yTarget === null) {
            tb.element.style.display = 'none';
            return;
        }

        tb.element.style.display = 'block';
        tb.element.style.left = boxLeft + 'px';
        tb.element.style.width = boxWidth + 'px';
        tb.element.style.top = '0px';
        tb.element.style.height = chartH + 'px';

        const targetTop = Math.min(yEntry, yTarget);
        const targetH = Math.max(Math.abs(yTarget - yEntry), 3);
        tb.targetEl.style.top = targetTop + 'px';
        tb.targetEl.style.height = targetH + 'px';

        const slTop = Math.min(yEntry, ySL);
        const slH = Math.max(Math.abs(ySL - yEntry), 3);
        tb.slEl.style.top = slTop + 'px';
        tb.slEl.style.height = slH + 'px';

        tb.entryLineEl.style.top = yEntry + 'px';
    });
}

function syncFutTradeBoxes() {
    const futEl = document.getElementById('tv-fut');
    if (!futEl || !seriesFutCandle || !chartFut || !chartFut.timeScale) return;
    const chartH = futEl.clientHeight;
    const chartW = futEl.clientWidth;
    const timeScale = chartFut.timeScale();

    futTradeBoxes.forEach(tb => {
        if (!onlyTradesMode) {
            tb.element.style.display = 'none';
            return;
        }

        const x1 = tb.entrySnap ? timeScale.timeToCoordinate(tb.entrySnap) : null;
        let x2 = tb.exitSnap ? timeScale.timeToCoordinate(tb.exitSnap) : null;

        if (x2 === null && x1 !== null) {
            x2 = chartW - 65;
        }

        if (x1 === null && x2 === null) {
            tb.element.style.display = 'none';
            return;
        }

        const leftCoord = x1 !== null ? x1 : 0;
        const rightCoord = x2 !== null ? x2 : chartW - 65;
        const boxLeft = Math.min(leftCoord, rightCoord);
        const boxWidth = Math.max(Math.abs(rightCoord - leftCoord), 16);

        if (boxLeft + boxWidth < -40 || boxLeft > chartW + 40) {
            tb.element.style.display = 'none';
            return;
        }

        const yEntry = getPriceCoordFut(tb.entryPrice, chartH);
        const ySL = getPriceCoordFut(tb.slPrice, chartH);
        const yTarget = getPriceCoordFut(tb.targetPrice, chartH);

        if (yEntry === null || ySL === null || yTarget === null) {
            tb.element.style.display = 'none';
            return;
        }

        tb.element.style.display = 'block';
        tb.element.style.left = boxLeft + 'px';
        tb.element.style.width = boxWidth + 'px';
        tb.element.style.top = '0px';
        tb.element.style.height = chartH + 'px';

        const targetTop = Math.min(yEntry, yTarget);
        const targetH = Math.max(Math.abs(yTarget - yEntry), 3);
        tb.targetEl.style.top = targetTop + 'px';
        tb.targetEl.style.height = targetH + 'px';

        const slTop = Math.min(yEntry, ySL);
        const slH = Math.max(Math.abs(ySL - yEntry), 3);
        tb.slEl.style.top = slTop + 'px';
        tb.slEl.style.height = slH + 'px';

        tb.entryLineEl.style.top = yEntry + 'px';
    });
}

function syncShadedBoxes() {
    const spotEl = document.getElementById('tv-spot');
    if (!spotEl || !seriesCandle) {
        requestAnimationFrame(syncShadedBoxes);
        return;
    }
    const chartH = spotEl.clientHeight;
    const chartW = spotEl.clientWidth;

    shadedDivs.forEach(box => {
        if (!smcLegendState[box.tf]) {
            box.element.style.display = 'none';
            return;
        }

        const yTop = getPriceCoord(box.topPrice, chartH);
        const yBottom = getPriceCoord(box.bottomPrice, chartH);

        if (yTop !== null && yBottom !== null) {
            const topPixel = Math.min(yTop, yBottom);
            const height = Math.max(Math.abs(yBottom - yTop), 3);

            if (topPixel + height < -20 || topPixel > chartH + 20) {
                box.element.style.display = 'none';
                return;
            }

            box.element.style.display = 'block';
            box.element.style.top = topPixel + 'px';
            box.element.style.height = height + 'px';

            let leftPx = 0;
            if (box.candleTime && chartSpot && chartSpot.timeScale) {
                const xCoord = chartSpot.timeScale().timeToCoordinate(box.candleTime);
                if (xCoord !== null && xCoord > 0) {
                    leftPx = Math.min(xCoord, Math.max(0, chartW - 90));
                }
            }
            box.element.style.left = leftPx + 'px';
            box.element.style.right = '65px';
        } else {
            box.element.style.display = 'none';
        }
    });

    syncTradeBoxes();
    syncFutTradeBoxes();

    requestAnimationFrame(syncShadedBoxes);
}
requestAnimationFrame(syncShadedBoxes);

let soundEnabled = true;
let audioCtx = null;
let seenAlertKeys = new Set();

function toggleSound() {
    soundEnabled = !soundEnabled;
    const btn = document.getElementById('sound-toggle-btn');
    if (btn) {
        btn.innerText = soundEnabled ? '🔔 Sound: ON' : '🔕 Sound: OFF';
        btn.style.color = soundEnabled ? '#4caf50' : '#888';
    }
}

function playInstAlertSound(type) {
    if (!soundEnabled) return;
    try {
        if (!audioCtx) {
            audioCtx = new (window.AudioContext || window.webkitAudioContext)();
        }
        if (audioCtx.state === 'suspended') {
            audioCtx.resume();
        }
        const osc = audioCtx.createOscillator();
        const gain = audioCtx.createGain();
        osc.connect(gain);
        gain.connect(audioCtx.destination);

        const now = audioCtx.currentTime;
        if (type.includes('PE_WRITING') || type.includes('CE_BUYING') || type.includes('BULL')) {
            osc.frequency.setValueAtTime(587.33, now);
            osc.frequency.exponentialRampToValueAtTime(880.0, now + 0.15);
        } else {
            osc.frequency.setValueAtTime(880.0, now);
            osc.frequency.exponentialRampToValueAtTime(587.33, now + 0.15);
        }
        gain.gain.setValueAtTime(0.2, now);
        gain.gain.exponentialRampToValueAtTime(0.001, now + 0.35);
        osc.start(now);
        osc.stop(now + 0.35);
    } catch (e) {
        console.warn('Audio play error:', e);
    }
}

function handleInstAlerts(alerts) {
    const container = document.getElementById('inst-alert-container');
    if (!container) return;
    if (!alerts || !Array.isArray(alerts) || alerts.length === 0) {
        container.innerHTML = '';
        return;
    }

    const recentAlerts = alerts.slice(-3);

    recentAlerts.forEach(al => {
        const key = `${al.time}_${al.type}_${al.cr}`;
        if (!seenAlertKeys.has(key)) {
            seenAlertKeys.add(key);
            playInstAlertSound(al.type);
        }
    });

    container.innerHTML = '';
    recentAlerts.slice().reverse().forEach(al => {
        const div = document.createElement('div');
        div.style.padding = '7px 14px';
        div.style.borderRadius = '6px';
        div.style.fontSize = '12px';
        div.style.display = 'flex';
        div.style.justifyContent = 'space-between';
        div.style.alignItems = 'center';
        div.style.boxShadow = '0 2px 10px rgba(0,0,0,0.5)';

        let border = '#444';
        let badgeColor = '#fff';
        let badgeBg = '#333';
        let title = al.side.replace('_', ' ');

        if (al.type === 'PE_WRITING') {
            border = '#00E676';
            badgeBg = 'rgba(0, 230, 118, 0.2)';
            badgeColor = '#00E676';
        } else if (al.type === 'CE_WRITING') {
            border = '#D500F9';
            badgeBg = 'rgba(213, 0, 249, 0.2)';
            badgeColor = '#E040FB';
        } else if (al.type === 'CE_BUYING') {
            border = '#00B0FF';
            badgeBg = 'rgba(0, 176, 255, 0.2)';
            badgeColor = '#40C4FF';
        } else if (al.type === 'PE_BUYING') {
            border = '#FF3D00';
            badgeBg = 'rgba(255, 61, 0, 0.2)';
            badgeColor = '#FF6E40';
        } else if (al.type === 'ICEBERG_BULL') {
            border = '#00E5FF';
            badgeBg = 'rgba(0, 229, 255, 0.2)';
            badgeColor = '#00E5FF';
        } else if (al.type === 'ICEBERG_BEAR') {
            border = '#FF1744';
            badgeBg = 'rgba(255, 23, 68, 0.2)';
            badgeColor = '#FF5252';
        }

        div.style.background = 'rgba(26, 26, 26, 0.95)';
        div.style.border = `1px solid ${border}`;

        div.innerHTML = `
            <div style="display:flex; align-items:center; gap:8px;">
                <span style="background:${badgeBg}; color:${badgeColor}; font-weight:bold; padding:2px 8px; border-radius:4px; font-size:11px;">
                    ${al.time_str || ''} &bull; ${title}
                </span>
                <span style="color:#e0e0e0; font-weight:500;">${al.text}</span>
            </div>
            <div style="font-weight:bold; color:${badgeColor}; font-size:13px; margin-left:12px; white-space:nowrap;">
                ₹${al.cr} Cr
            </div>
        `;
        container.appendChild(div);
    });
}

let markerMode = 'all';

function cycleMarkerMode() {
    const modes = ['all', 'inst', 'none'];
    const labels = {
        'all': '🎯 Markers: All',
        'inst': '⚡ Markers: Inst & Iceberg',
        'none': '🚫 Markers: OFF'
    };
    const colors = {
        'all': '#ffca28',
        'inst': '#00e676',
        'none': '#888'
    };
    const nextIdx = (modes.indexOf(markerMode) + 1) % modes.length;
    markerMode = modes[nextIdx];
    const btn = document.getElementById('marker-toggle-btn');
    if (btn) {
        btn.innerText = labels[markerMode];
        btn.style.color = colors[markerMode];
    }
    applyMarkers();
}

function applyMarkers() {
    if (!latestChartData) return;

    const isStrategyMarker = m => {
        if (!m) return false;
        if (m.category === 'smc_strategy') return true;
        const txt = m.text || '';
        return txt.includes('BUY_') || txt.includes('EXIT') || txt.includes('ACTIVE') || txt.includes('FUT_LONG') || txt.includes('FUT_SHORT');
    };

    if (seriesCandle) {
        const allMarkers = (latestChartData.markers || []).filter(m => !isStrategyMarker(m));
        if (markerMode === 'none') {
            seriesCandle.setMarkers([]);
        } else if (markerMode === 'inst') {
            seriesCandle.setMarkers(allMarkers.filter(m => m.category === 'inst' || m.category === 'iceberg' || m.category === 'signal'));
        } else {
            // 'all': Show all orderflow markers (Option Buying/Selling, Iceberg Absorption, Exhaustion, Divergence, etc.)
            const filtered = allMarkers.filter(m => {
                if (m.category && m.category.startsWith('smc_')) {
                    const tf = m.category.replace('smc_', '').toUpperCase();
                    return smcLegendState[tf] !== false;
                }
                return true;
            });
            seriesCandle.setMarkers(filtered);
        }
    }

    if (seriesFutCandle) {
        const allFutMarkers = (latestChartData.fut_markers || []).filter(m => !isStrategyMarker(m));
        if (markerMode === 'none') {
            seriesFutCandle.setMarkers([]);
        } else if (markerMode === 'inst') {
            seriesFutCandle.setMarkers(allFutMarkers.filter(m => m.category === 'absorption' || m.category === 'rapid_oi' || m.category === 'divergence'));
        } else {
            seriesFutCandle.setMarkers(allFutMarkers);
        }
    }
}

function updateFeedStatus(data) {
    const badge = document.getElementById('feed-status-badge');
    const dot = document.getElementById('feed-status-dot');
    const text = document.getElementById('feed-status-text');
    if (!badge || !dot || !text) return;

    if (data && data.is_live) {
        badge.style.background = 'rgba(0, 230, 118, 0.15)';
        badge.style.borderColor = '#00e676';
        badge.style.color = '#69f0ae';
        badge.title = 'Streaming live WebSocket ticks on ws://localhost:8765';
        dot.style.background = '#00e676';
        text.innerText = 'Live Feed: Streaming';
    } else {
        badge.style.background = 'rgba(255, 152, 0, 0.15)';
        badge.style.borderColor = '#ff9800';
        badge.style.color = '#ffb74d';
        const dateStr = (data && data.last_date) ? ` (${data.last_date})` : '';
        badge.title = 'Serving cached/historical data. Live WebSocket is reconnecting in background on ws://localhost:8765...';
        dot.style.background = '#ff9800';
        text.innerText = `Historical Data${dateStr} • WS Retrying...`;
    }
}

let latestChartData = null;

async function renderTvCharts(skipFetch = false) {
    if (!skipFetch) {
        const data = await fetchTvChart(currentIndex, currentSpotTf);
        if (!data || data.error) {
            updateFeedStatus(data);
            return;
        }
        latestChartData = data;
    }

    if (!latestChartData) return;
    const data = latestChartData;

    if (!skipFetch) {
        updateFeedStatus(data);

        // Build fast timestamp map for all 6 charts
        chartDataByTime.clear();
        if (data.candles) {
            const buyMap = new Map((data.ce_buy_cvd || []).map(d => [d.time, d]));
            const sellMap = new Map((data.ce_sell_cvd || []).map(d => [d.time, d]));
            const ceOiMap = new Map((data.ce_oi || []).map(d => [d.time, d]));
            const peOiMap = new Map((data.pe_oi || []).map(d => [d.time, d]));
            const futCandleMap = new Map((data.fut_candles || []).map(d => [d.time, d]));
            const futCvdMap = new Map((data.fut_cvd || []).map(d => [d.time, d]));
            const futOiMap = new Map((data.fut_oi || []).map(d => [d.time, d]));
            const deltaMap = new Map((data.delta || []).map(d => [d.time, d]));
            const spotVwapMap = new Map((data.spot_vwap || []).map(d => [d.time, d.value]));
            const futVwapMap = new Map((data.fut_vwap || []).map(d => [d.time, d.value]));

            data.candles.forEach(c => {
                const bPt = buyMap.get(c.time);
                chartDataByTime.set(c.time, {
                    candle: c,
                    buyPt: bPt,
                    sellPt: sellMap.get(c.time),
                    cePoint: ceOiMap.get(c.time),
                    pePoint: peOiMap.get(c.time),
                    optNetCvd: bPt ? bPt.net_buy_cvd : 0,
                    futCandle: futCandleMap.get(c.time),
                    futCvdPt: futCvdMap.get(c.time),
                    futOiPt: futOiMap.get(c.time),
                    deltaPt: deltaMap.get(c.time),
                    spotVwap: spotVwapMap.get(c.time),
                    futVwap: futVwapMap.get(c.time)
                });
            });
        }

        // 1. Populate Left Side (Spot & Options)
        seriesCandle.setData(data.candles || []);
        if (seriesSpotVwap) seriesSpotVwap.setData(data.spot_vwap || []);

        // VWAP-style Gamma Flip Line, Call/Put Gamma Walls & Signed Net GEX Strip on Spot Chart
        const flipLineData = [];
        const gexHistData = [];
        const callWallData = [];
        const putWallData = [];
        if (data.strike_oi_frames && data.candles) {
            for (const c of data.candles) {
                const fr = data.strike_oi_frames[String(c.time)];
                if (!fr) continue;
                if (fr.fl != null) {
                    flipLineData.push({
                        time: c.time,
                        value: Number(fr.fl),
                        color: fr.gx >= 0 ? '#00e5ff' : '#ff9100',
                    });
                }
                if (fr.gv != null) {
                    const gVal = Number(fr.gv);
                    gexHistData.push({
                        time: c.time,
                        value: gVal,
                        color: gVal >= 0 ? 'rgba(0, 229, 255, 0.42)' : 'rgba(255, 145, 0, 0.48)',
                    });
                }
                if (fr.cw != null) {
                    callWallData.push({ time: c.time, value: Number(fr.cw) });
                }
                if (fr.pw != null) {
                    putWallData.push({ time: c.time, value: Number(fr.pw) });
                }
            }
        }
        if (seriesGammaFlip) seriesGammaFlip.setData(flipLineData);
        if (seriesGexHist) seriesGexHist.setData(gexHistData);
        if (seriesCallWall) seriesCallWall.setData(callWallData);
        if (seriesPutWall) seriesPutWall.setData(putWallData);

        // Combined Options CVD
        if (data.delta) seriesOptDelta.setData(data.delta);
        if (data.ce_buy_cvd) seriesCeBuyCvd.setData(data.ce_buy_cvd);
        if (data.pe_buy_cvd) seriesPeBuyCvd.setData(data.pe_buy_cvd);
        if (data.ce_sell_cvd) seriesCeSellCvd.setData(data.ce_sell_cvd);
        if (data.pe_sell_cvd) seriesPeSellCvd.setData(data.pe_sell_cvd);
        if (data.net_buy_cvd) seriesNetOptCvd.setData(data.net_buy_cvd);

        // Options OI
        if (data.ce_oi) seriesCeOi.setData(data.ce_oi);
        if (data.pe_oi) seriesPeOi.setData(data.pe_oi);
        if (data.ce_oi_cum) seriesCeOiCum.setData(data.ce_oi_cum);
        if (data.pe_oi_cum) seriesPeOiCum.setData(data.pe_oi_cum);

        // 2. Populate Right Side (Futures & Orderflow)
        if (data.fut_candles) seriesFutCandle.setData(data.fut_candles);
        if (seriesFutVwap) seriesFutVwap.setData(data.fut_vwap || []);
        if (data.fut_delta) seriesFutDelta.setData(data.fut_delta);
        if (data.fut_cvd) seriesFutNetCvd.setData(data.fut_cvd);
        if (data.fut_buy_cvd) seriesFutBuyCvd.setData(data.fut_buy_cvd);
        if (data.fut_sell_cvd) seriesFutSellCvd.setData(data.fut_sell_cvd);
        if (data.fut_oi) seriesFutOi.setData(data.fut_oi);
        if (data.fut_oi_cum) seriesFutOiCum.setData(data.fut_oi_cum);

        if (data.inst_alerts) handleInstAlerts(data.inst_alerts);

        if (data.candles && data.candles.length > 0) {
            if (currentHoverTime && chartDataByTime.has(Number(currentHoverTime))) {
                updateInspectorBanners(currentHoverTime);
            } else {
                updateInspectorBanners(data.candles[data.candles.length - 1].time);
            }

            if (!isInitialRangeSet) {
                const totalBars = data.candles.length;
                if (totalBars > 0) {
                    isSyncingRange = true;
                    const fromIdx = Math.max(0, totalBars - 80);
                    const toIdx = totalBars + 2;
                    const allCharts = [chartSpot, chartOptCvd, chartOptOi, chartFut, chartFutCvd, chartFutOi];
                    allCharts.forEach(c => {
                        try {
                            if (c && c.timeScale) c.timeScale().setVisibleLogicalRange({ from: fromIdx, to: toIdx });
                        } catch (e) { }
                    });
                    isSyncingRange = false;
                    isInitialRangeSet = true;
                }
            }
        }
    }

    applyMarkers();

    activePriceLines.forEach(item => {
        try {
            if (item && item.series && item.line) item.series.removePriceLine(item.line);
            else if (seriesCandle) seriesCandle.removePriceLine(item);
        } catch (e) { }
    });
    activePriceLines = [];

    shadedDivs.forEach(box => box.element.remove());
    shadedDivs = [];

    const container = document.getElementById('tv-spot');
    container.style.position = 'relative';
    container.style.overflow = 'hidden';

    if (data.smc_zones) {
        renderSmcLegend();
        data.smc_zones.forEach(zone => {
            if (!smcLegendState[zone.tf]) return;

            const lineStyle = zone.type === 'ob' ? 0 : 2;
            const lineWidth = zone.type === 'ob' ? 2 : 1;

            const plTop = seriesCandle.createPriceLine({
                price: zone.top, color: zone.border, lineWidth, lineStyle, axisLabelVisible: false, title: `[${zone.tf} ${zone.type.toUpperCase()}]`
            });
            const plBtm = seriesCandle.createPriceLine({
                price: zone.bottom, color: zone.border, lineWidth, lineStyle, axisLabelVisible: false, title: ''
            });
            activePriceLines.push({ series: seriesCandle, line: plTop });
            activePriceLines.push({ series: seriesCandle, line: plBtm });

            const div = document.createElement('div');
            div.style.position = 'absolute';
            div.style.left = '0';
            div.style.right = '65px';
            div.style.backgroundColor = zone.fill;
            div.style.pointerEvents = 'none';
            div.style.zIndex = '5';
            div.style.boxSizing = 'border-box';
            div.style.borderTop = `1px ${zone.type === 'ob' ? 'solid' : 'dashed'} ${zone.border}`;
            div.style.borderBottom = `1px ${zone.type === 'ob' ? 'solid' : 'dashed'} ${zone.border}`;
            div.style.borderLeft = `3px solid ${zone.border}`;

            if (zone.time_str) {
                const tag = document.createElement('span');
                tag.style.position = 'absolute';
                tag.style.left = '4px';
                tag.style.top = '1px';
                tag.style.fontSize = '9px';
                tag.style.fontWeight = 'bold';
                tag.style.color = zone.border;
                tag.style.backgroundColor = 'rgba(10, 10, 10, 0.85)';
                tag.style.padding = '0 4px';
                tag.style.borderRadius = '2px';
                tag.style.border = `1px solid ${zone.border}`;
                tag.innerText = `📍 ${zone.tf} ${zone.type.toUpperCase()} • ${zone.time_str}`;
                div.appendChild(tag);
            }

            container.appendChild(div);

            shadedDivs.push({
                element: div,
                topPrice: zone.top,
                bottomPrice: zone.bottom,
                tf: zone.tf,
                candleTime: zone.candle_time
            });
        });
    }

    // Render Market Profile (TPO) & Volume Profile (VP) Reference Lines
    if (showProfileLines && data.profile_levels) {
        const pl = data.profile_levels;
        const isComp = !!pl.is_composite;

        // Spot Chart Reference Lines
        if (seriesCandle) {
            if (isComp && pl.composite) {
                // --- MACRO / POSITIONAL (1H, 4H): Composite Profile & Naked POCs ---
                const comp = pl.composite;
                if (comp.vp_poc) {
                    const l = seriesCandle.createPriceLine({
                        price: comp.vp_poc,
                        color: '#ffd700',
                        lineWidth: 2,
                        lineStyle: 0,
                        axisLabelVisible: true,
                        title: `C-VPOC: ${comp.vp_poc.toFixed(1)}`
                    });
                    activePriceLines.push({ series: seriesCandle, line: l });
                }
                if (comp.vp_vah) {
                    const l = seriesCandle.createPriceLine({
                        price: comp.vp_vah,
                        color: '#00e5ff',
                        lineWidth: 2,
                        lineStyle: 2,
                        axisLabelVisible: true,
                        title: `C-VAH: ${comp.vp_vah.toFixed(1)}`
                    });
                    activePriceLines.push({ series: seriesCandle, line: l });
                }
                if (comp.vp_val) {
                    const l = seriesCandle.createPriceLine({
                        price: comp.vp_val,
                        color: '#00e5ff',
                        lineWidth: 2,
                        lineStyle: 2,
                        axisLabelVisible: true,
                        title: `C-VAL: ${comp.vp_val.toFixed(1)}`
                    });
                    activePriceLines.push({ series: seriesCandle, line: l });
                }
                if (comp.tpo_poc) {
                    const l = seriesCandle.createPriceLine({
                        price: comp.tpo_poc,
                        color: '#ff007f',
                        lineWidth: 2,
                        lineStyle: 0,
                        axisLabelVisible: true,
                        title: `C-TPO POC: ${comp.tpo_poc.toFixed(1)}`
                    });
                    activePriceLines.push({ series: seriesCandle, line: l });
                }
                if (comp.tpo_vah) {
                    const l = seriesCandle.createPriceLine({
                        price: comp.tpo_vah,
                        color: '#b388ff',
                        lineWidth: 1,
                        lineStyle: 1,
                        axisLabelVisible: true,
                        title: `C-TPO VAH: ${comp.tpo_vah.toFixed(1)}`
                    });
                    activePriceLines.push({ series: seriesCandle, line: l });
                }
                if (comp.tpo_val) {
                    const l = seriesCandle.createPriceLine({
                        price: comp.tpo_val,
                        color: '#b388ff',
                        lineWidth: 1,
                        lineStyle: 1,
                        axisLabelVisible: true,
                        title: `C-TPO VAL: ${comp.tpo_val.toFixed(1)}`
                    });
                    activePriceLines.push({ series: seriesCandle, line: l });
                }
                // Naked POCs
                if (pl.naked_pocs && pl.naked_pocs.length > 0) {
                    pl.naked_pocs.forEach(np => {
                        const l = seriesCandle.createPriceLine({
                            price: np.poc,
                            color: '#ff5252',
                            lineWidth: 1,
                            lineStyle: 2,
                            axisLabelVisible: true,
                            title: `nPOC (${np.date.slice(5)}): ${np.poc.toFixed(1)}`
                        });
                        activePriceLines.push({ series: seriesCandle, line: l });
                    });
                }
            } else {
                // --- INTRADAY SCALPS (1M, 5M, 15M): Developing Session Profile ---
                // 1. Volume Profile (VPOC, VAH, VAL) - Gold / Cyan
                if (pl.spot_vp) {
                    if (pl.spot_vp.poc) {
                        const l = seriesCandle.createPriceLine({
                            price: pl.spot_vp.poc,
                            color: '#ffd700',
                            lineWidth: 2,
                            lineStyle: 0,
                            axisLabelVisible: true,
                            title: `VPOC: ${pl.spot_vp.poc.toFixed(1)}`
                        });
                        activePriceLines.push({ series: seriesCandle, line: l });
                    }
                    if (pl.spot_vp.vah) {
                        const l = seriesCandle.createPriceLine({
                            price: pl.spot_vp.vah,
                            color: '#00e5ff',
                            lineWidth: 1,
                            lineStyle: 2,
                            axisLabelVisible: true,
                            title: `V-VAH: ${pl.spot_vp.vah.toFixed(1)}`
                        });
                        activePriceLines.push({ series: seriesCandle, line: l });
                    }
                    if (pl.spot_vp.val) {
                        const l = seriesCandle.createPriceLine({
                            price: pl.spot_vp.val,
                            color: '#00e5ff',
                            lineWidth: 1,
                            lineStyle: 2,
                            axisLabelVisible: true,
                            title: `V-VAL: ${pl.spot_vp.val.toFixed(1)}`
                        });
                        activePriceLines.push({ series: seriesCandle, line: l });
                    }
                }
                // 2. Market Profile (TPO POC, VAH, VAL) - Magenta / Purple
                if (pl.spot_tpo) {
                    if (pl.spot_tpo.poc) {
                        const l = seriesCandle.createPriceLine({
                            price: pl.spot_tpo.poc,
                            color: '#ff007f',
                            lineWidth: 2,
                            lineStyle: 0,
                            axisLabelVisible: true,
                            title: `TPO POC: ${pl.spot_tpo.poc.toFixed(1)}`
                        });
                        activePriceLines.push({ series: seriesCandle, line: l });
                    }
                    if (pl.spot_tpo.vah) {
                        const l = seriesCandle.createPriceLine({
                            price: pl.spot_tpo.vah,
                            color: '#b388ff',
                            lineWidth: 1,
                            lineStyle: 1,
                            axisLabelVisible: true,
                            title: `TPO VAH: ${pl.spot_tpo.vah.toFixed(1)}`
                        });
                        activePriceLines.push({ series: seriesCandle, line: l });
                    }
                    if (pl.spot_tpo.val) {
                        const l = seriesCandle.createPriceLine({
                            price: pl.spot_tpo.val,
                            color: '#b388ff',
                            lineWidth: 1,
                            lineStyle: 1,
                            axisLabelVisible: true,
                            title: `TPO VAL: ${pl.spot_tpo.val.toFixed(1)}`
                        });
                        activePriceLines.push({ series: seriesCandle, line: l });
                    }
                }
                // 3. Initial Balance (IB High / Low) - Amber
                if (pl.initial_balance) {
                    if (pl.initial_balance.ib_high) {
                        const l = seriesCandle.createPriceLine({
                            price: pl.initial_balance.ib_high,
                            color: '#ff9800',
                            lineWidth: 1,
                            lineStyle: 3,
                            axisLabelVisible: true,
                            title: `IB-H: ${pl.initial_balance.ib_high.toFixed(1)}`
                        });
                        activePriceLines.push({ series: seriesCandle, line: l });
                    }
                    if (pl.initial_balance.ib_low) {
                        const l = seriesCandle.createPriceLine({
                            price: pl.initial_balance.ib_low,
                            color: '#ff9800',
                            lineWidth: 1,
                            lineStyle: 3,
                            axisLabelVisible: true,
                            title: `IB-L: ${pl.initial_balance.ib_low.toFixed(1)}`
                        });
                        activePriceLines.push({ series: seriesCandle, line: l });
                    }
                }
                // 4. Previous Day TPO POC - Gray
                if (pl.prev_spot_tpo && pl.prev_spot_tpo.poc) {
                    const l = seriesCandle.createPriceLine({
                        price: pl.prev_spot_tpo.poc,
                        color: '#90a4ae',
                        lineWidth: 1,
                        lineStyle: 2,
                        axisLabelVisible: true,
                        title: `d-1 POC: ${pl.prev_spot_tpo.poc.toFixed(1)}`
                    });
                    activePriceLines.push({ series: seriesCandle, line: l });
                }
            }
        }

        // Futures Chart Reference Lines
        if (seriesFutCandle) {
            if (isComp && pl.composite) {
                const comp = pl.composite;
                if (comp.vp_poc) {
                    const l = seriesFutCandle.createPriceLine({
                        price: comp.vp_poc,
                        color: '#ffd700',
                        lineWidth: 2,
                        lineStyle: 0,
                        axisLabelVisible: true,
                        title: `FUT C-VPOC: ${comp.vp_poc.toFixed(1)}`
                    });
                    activePriceLines.push({ series: seriesFutCandle, line: l });
                }
                if (comp.vp_vah) {
                    const l = seriesFutCandle.createPriceLine({
                        price: comp.vp_vah,
                        color: '#00e5ff',
                        lineWidth: 2,
                        lineStyle: 2,
                        axisLabelVisible: true,
                        title: `FUT C-VAH: ${comp.vp_vah.toFixed(1)}`
                    });
                    activePriceLines.push({ series: seriesFutCandle, line: l });
                }
                if (comp.vp_val) {
                    const l = seriesFutCandle.createPriceLine({
                        price: comp.vp_val,
                        color: '#00e5ff',
                        lineWidth: 2,
                        lineStyle: 2,
                        axisLabelVisible: true,
                        title: `FUT C-VAL: ${comp.vp_val.toFixed(1)}`
                    });
                    activePriceLines.push({ series: seriesFutCandle, line: l });
                }
                if (comp.tpo_poc) {
                    const l = seriesFutCandle.createPriceLine({
                        price: comp.tpo_poc,
                        color: '#ff007f',
                        lineWidth: 2,
                        lineStyle: 0,
                        axisLabelVisible: true,
                        title: `FUT C-TPO POC: ${comp.tpo_poc.toFixed(1)}`
                    });
                    activePriceLines.push({ series: seriesFutCandle, line: l });
                }
                if (comp.tpo_vah) {
                    const l = seriesFutCandle.createPriceLine({
                        price: comp.tpo_vah,
                        color: '#b388ff',
                        lineWidth: 1,
                        lineStyle: 1,
                        axisLabelVisible: true,
                        title: `FUT C-TPO VAH: ${comp.tpo_vah.toFixed(1)}`
                    });
                    activePriceLines.push({ series: seriesFutCandle, line: l });
                }
                if (comp.tpo_val) {
                    const l = seriesFutCandle.createPriceLine({
                        price: comp.tpo_val,
                        color: '#b388ff',
                        lineWidth: 1,
                        lineStyle: 1,
                        axisLabelVisible: true,
                        title: `FUT C-TPO VAL: ${comp.tpo_val.toFixed(1)}`
                    });
                    activePriceLines.push({ series: seriesFutCandle, line: l });
                }
                if (pl.naked_pocs && pl.naked_pocs.length > 0) {
                    pl.naked_pocs.forEach(np => {
                        const l = seriesFutCandle.createPriceLine({
                            price: np.poc,
                            color: '#ff5252',
                            lineWidth: 1,
                            lineStyle: 2,
                            axisLabelVisible: true,
                            title: `nPOC (${np.date.slice(5)}): ${np.poc.toFixed(1)}`
                        });
                        activePriceLines.push({ series: seriesFutCandle, line: l });
                    });
                }
            } else {
                // Futures Volume Profile
                if (pl.fut_vp) {
                    if (pl.fut_vp.poc) {
                        const l = seriesFutCandle.createPriceLine({
                            price: pl.fut_vp.poc,
                            color: '#ffd700',
                            lineWidth: 2,
                            lineStyle: 0,
                            axisLabelVisible: true,
                            title: `FUT VPOC: ${pl.fut_vp.poc.toFixed(1)}`
                        });
                        activePriceLines.push({ series: seriesFutCandle, line: l });
                    }
                    if (pl.fut_vp.vah) {
                        const l = seriesFutCandle.createPriceLine({
                            price: pl.fut_vp.vah,
                            color: '#00e5ff',
                            lineWidth: 1,
                            lineStyle: 2,
                            axisLabelVisible: true,
                            title: `FUT V-VAH: ${pl.fut_vp.vah.toFixed(1)}`
                        });
                        activePriceLines.push({ series: seriesFutCandle, line: l });
                    }
                    if (pl.fut_vp.val) {
                        const l = seriesFutCandle.createPriceLine({
                            price: pl.fut_vp.val,
                            color: '#00e5ff',
                            lineWidth: 1,
                            lineStyle: 2,
                            axisLabelVisible: true,
                            title: `FUT V-VAL: ${pl.fut_vp.val.toFixed(1)}`
                        });
                        activePriceLines.push({ series: seriesFutCandle, line: l });
                    }
                }
                // Futures Market Profile (TPO)
                if (pl.fut_tpo) {
                    if (pl.fut_tpo.poc) {
                        const l = seriesFutCandle.createPriceLine({
                            price: pl.fut_tpo.poc,
                            color: '#ff007f',
                            lineWidth: 2,
                            lineStyle: 0,
                            axisLabelVisible: true,
                            title: `FUT TPO POC: ${pl.fut_tpo.poc.toFixed(1)}`
                        });
                        activePriceLines.push({ series: seriesFutCandle, line: l });
                    }
                    if (pl.fut_tpo.vah) {
                        const l = seriesFutCandle.createPriceLine({
                            price: pl.fut_tpo.vah,
                            color: '#b388ff',
                            lineWidth: 1,
                            lineStyle: 1,
                            axisLabelVisible: true,
                            title: `FUT TPO VAH: ${pl.fut_tpo.vah.toFixed(1)}`
                        });
                        activePriceLines.push({ series: seriesFutCandle, line: l });
                    }
                    if (pl.fut_tpo.val) {
                        const l = seriesFutCandle.createPriceLine({
                            price: pl.fut_tpo.val,
                            color: '#b388ff',
                            lineWidth: 1,
                            lineStyle: 1,
                            axisLabelVisible: true,
                            title: `FUT TPO VAL: ${pl.fut_tpo.val.toFixed(1)}`
                        });
                        activePriceLines.push({ series: seriesFutCandle, line: l });
                    }
                }
            }
        }
    }

    // Clean up any old trade boxes
    spotTradeBoxes.forEach(b => b.element.remove());
    spotTradeBoxes = [];
    futTradeBoxes.forEach(b => b.element.remove());
    futTradeBoxes = [];

    updateTradesOnlyButtons();
    updateStrategyHud(data);
}

function updateStrategyHud(data) {
    const hudContainer = document.getElementById('smc-strategy-hud');
    const statusText = document.getElementById('strategy-status-text');
    const winrateEl = document.getElementById('strategy-winrate');
    const pnlEl = document.getElementById('strategy-pnl');
    const statusDot = document.getElementById('strategy-status-dot');
    if (!hudContainer || !statusText) return;

    if (data.profile_levels) {
        const pl = data.profile_levels;
        const isComp = !!pl.is_composite;

        hudContainer.style.borderColor = '#1e293b';
        hudContainer.style.background = '#161a1d';

        if (statusDot) {
            statusDot.style.background = isComp ? '#00e5ff' : '#00e676';
            statusDot.style.boxShadow = isComp ? '0 0 10px #00e5ff' : '0 0 10px #00e676';
        }

        if (isComp && pl.composite) {
            const comp = pl.composite;
            const npList = (pl.naked_pocs || []).slice(-3).map(n => `<span style="color:#ff5252; font-weight:bold;">${n.poc.toFixed(0)}</span> (${n.date.slice(5)})`).join(', ') || 'None';
            statusText.innerHTML =
                `<strong style="color:#00e5ff;">MACRO VOLUME:</strong> C-VPOC <strong style="color:#ffd700;">${comp.vp_poc ? comp.vp_poc.toFixed(1) : '--'}</strong> &bull; ` +
                `VAH <span style="color:#00e5ff;">${comp.vp_vah ? comp.vp_vah.toFixed(1) : '--'}</span> &bull; ` +
                `VAL <span style="color:#00e5ff;">${comp.vp_val ? comp.vp_val.toFixed(1) : '--'}</span> ` +
                `&nbsp;&vert;&nbsp; ` +
                `<strong style="color:#ff007f;">MACRO TPO (TIME):</strong> POC <strong style="color:#ff007f;">${comp.tpo_poc ? comp.tpo_poc.toFixed(1) : '--'}</strong> &bull; ` +
                `VAH <span style="color:#b388ff;">${comp.tpo_vah ? comp.tpo_vah.toFixed(1) : '--'}</span> &bull; ` +
                `VAL <strong style="color:#b388ff;">${comp.tpo_val ? comp.tpo_val.toFixed(1) : '--'}</strong>`;

            if (winrateEl) {
                winrateEl.innerHTML = `Active nPOCs: ${npList}`;
            }
            if (pnlEl) {
                pnlEl.innerHTML = `Mode: <strong style="color:#4caf50;">Positional / Swing (10D)</strong>`;
            }
        } else {
            const svp = pl.spot_vp || {};
            const stpo = pl.spot_tpo || {};
            const ib = pl.initial_balance || {};
            const prev = pl.prev_spot_tpo || {};

            const tpoPocStr = stpo.poc ? stpo.poc.toFixed(1) : '--';
            const tpoVahStr = stpo.vah ? stpo.vah.toFixed(1) : '--';
            const tpoValStr = stpo.val ? stpo.val.toFixed(1) : '--';

            const vpPocStr = svp.poc ? svp.poc.toFixed(1) : '--';
            const vpVahStr = svp.vah ? svp.vah.toFixed(1) : '--';
            const vpValStr = svp.val ? svp.val.toFixed(1) : '--';

            statusText.innerHTML =
                `<strong style="color:#ff007f;">TPO (Market Profile):</strong> POC <strong style="color:#ff007f;">${tpoPocStr}</strong> &bull; VAH <span style="color:#b388ff;">${tpoVahStr}</span> &bull; VAL <span style="color:#b388ff;">${tpoValStr}</span> ` +
                `&nbsp;&vert;&nbsp; ` +
                `<strong style="color:#ffd700;">Volume Profile:</strong> VPOC <strong style="color:#ffd700;">${vpPocStr}</strong> &bull; VAH <span style="color:#00e5ff;">${vpVahStr}</span> &bull; VAL <span style="color:#00e5ff;">${vpValStr}</span>`;

            if (winrateEl) {
                winrateEl.innerHTML = `IB: <strong style="color:#ffb74d;">${ib.ib_low ? ib.ib_low.toFixed(1) : '--'} - ${ib.ib_high ? ib.ib_high.toFixed(1) : '--'}</strong>`;
            }
            if (pnlEl) {
                pnlEl.innerHTML = `d-1 POC: <strong style="color:#90a4ae;">${prev.poc ? prev.poc.toFixed(1) : '--'}</strong>`;
            }
        }
    }
}

async function switchTab(tab, event) {
    currentIndex = tab;
    seenAlertKeys.clear();
    isInitialRangeSet = false;
    document.querySelectorAll('.tab').forEach(t => t.classList.remove('active'));
    event.target.classList.add('active');

    // Update titles for Spot and Futures
    const spotTitleEl = document.getElementById('spot-chart-title');
    const futTitleEl = document.getElementById('fut-chart-title');
    if (spotTitleEl) spotTitleEl.innerText = `📊 ${tab.toUpperCase()} Spot (SMC)`;
    if (futTitleEl) futTitleEl.innerText = `📈 ${tab.toUpperCase()} Futures (Orderflow & Patterns)`;

    await renderTvCharts();
}

async function switchSpotTf(tf, event) {
    currentSpotTf = tf;
    seenAlertKeys.clear();
    isInitialRangeSet = false;
    document.querySelectorAll('.spot-tf-btn').forEach(b => b.classList.remove('active'));
    event.target.classList.add('active');
    await renderTvCharts();
}

let updateTimeout;
async function updateLoop() {
    try {
        await renderTvCharts();
    } catch (e) {
        console.error(e);
    }
    updateTimeout = setTimeout(updateLoop, 2000);
}

(async function init() {
    initCharts();
    initStrikeOiCanvasEvents();
    applySubchartLayouts();
    handleResize();
    fetchNseParticipantOi();
    setInterval(fetchNseParticipantOi, 300000);
    await renderTvCharts();
    updateTimeout = setTimeout(updateLoop, 2000);
})();
