// ══════════════════════════════════════════════════════
// HexCiv WebSocket Server  v1.0
// 支援：30 人連線、多房間、封包廣播、JOIN 驗證
// 啟動方式：node server.js
// ══════════════════════════════════════════════════════

const { WebSocketServer } = require('ws');
const crypto = require('crypto');

// ── 管理員密碼：在 Render 的 Environment 設定 ADMIN_KEY 即可啟用「非房主也能踢人」。
//    沒設定就完全停用 ADMIN_KICK（任何人都無法用）。──
const ADMIN_KEY = process.env.ADMIN_KEY || '80467';  // 內建預設密碼；若在 Render 設了 ADMIN_KEY 環境變數則以環境變數為準
function isValidAdminKey(key){
  if(!ADMIN_KEY || typeof key !== 'string') return false;
  const a = crypto.createHash('sha256').update(key).digest();
  const b = crypto.createHash('sha256').update(ADMIN_KEY).digest();
  return crypto.timingSafeEqual(a, b);
}

// ── 把某位玩家踢出房間：通知本人、從房間移除、封鎖其 rejoinToken（不能用同一個身份重連）、
//    廣播 PLAYER_LEFT 讓大廳名單更新。reason: 'HOST_KICK' | 'ADMIN_KICK' | 'NOT_READY' ──
function kickPlayer(room, roomID, targetWs, targetPlayer, reason){
  if(!targetPlayer || targetPlayer._kicked) return;
  targetPlayer._kicked = true;
  if(targetPlayer.token){
    if(!room.bannedTokens) room.bannedTokens = new Set();
    room.bannedTokens.add(targetPlayer.token);
    if(room.playersByToken) room.playersByToken.delete(targetPlayer.token);
  }
  if(room.readyPlayers) delete room.readyPlayers[targetPlayer.playerID];
  if(targetPlayer._renameTimer){ clearTimeout(targetPlayer._renameTimer); targetPlayer._renameTimer = null; }

  try{ targetWs.send(JSON.stringify({ type: 'KICKED', roomID, payload: { reason } })); }catch(e){}
  room.players.delete(targetWs);
  _pendingBatches.delete(targetWs);

  const livePlayerCount = Array.from(room.players.values()).filter(p => p.role !== 'SPECTATOR').length;
  const liveSpecCount   = room.players.size - livePlayerCount;
  console.log(`[Kick] ${targetPlayer.name}（玩家${targetPlayer.playerID}）被踢出房間 ${roomID}，原因：${reason}`);
  logReplayEvent(room, 'PLAYER_KICKED', { playerID: targetPlayer.playerID, reason }, targetPlayer.playerID);
  broadcast(room, {
    type: 'PLAYER_LEFT',
    payload: {
      playerID:       targetPlayer.playerID,
      name:           targetPlayer.name,
      role:           targetPlayer.role || 'PLAYER',
      playerCount:    livePlayerCount,
      spectatorCount: liveSpecCount,
    }
  });
  try{ targetWs.close(); }catch(e){}
}

function findRoomPlayerByPID(room, pid){
  for(const [w, p] of room.players){ if(p.playerID === pid) return [w, p]; }
  return null;
}

// ── 對局紀錄／回放：不寫入磁碟（免費方案沒有 Volume 也能用），
//    改成存在記憶體裡，玩家可隨時用 EXPORT_REPLAY 請求下載到自己電腦 ──

const PORT     = process.env.PORT || 8080;   // Render 等平台會用環境變數指定實際對外的 port
const MAX_ROOM = 50;        // 一般地圖最多玩家數
const MAX_ROOM_BIG = 100;   // 大地圖最多玩家數
function isBigMap(mt){ return mt === 'BIG_MAP' || mt === 'TEST_BIG'; }
function roomCap(room){ return isBigMap(room.lobbyMapType) ? MAX_ROOM_BIG : MAX_ROOM; }
const MAX_SPECTATORS = 10;   // 每房間最多觀察者數，獨立名額，不佔玩家的 50 人上限

// ⏱️ 每回合行動時間限制（秒）── IGO-UGO 制下，輪到的陣營全員行動的思考時間上限。
//    時間到會強制結束該陣營回合、換對方行動。要調整回合秒數，直接改這個數字即可。
const TURN_TIME_LIMIT_SECONDS = 60;

// 🧠 回放紀錄上限：logReplayEvent 原本會無上限一直 push，長時間對局會讓記憶體
//    持續增長。超過這個筆數就把最舊的事件丟掉，只保留最近 N 筆（第二層保險，
//    主因是下面 batch 傳送迴圈的 bug，但這裡也一起補強避免正常對局跑很久累積出問題）。
const MAX_REPLAY_EVENTS = 40000;
// 事件改存成「已轉成 JSON 的字串」（比 JS 物件省約 2/3 記憶體）。超過上限時一次丟掉一批最舊的，
// 避免每筆事件都對大陣列做 splice（O(n)）。
const REPLAY_TRIM_BATCH = 2000;

// rooms Map：roomID → { players: Map<ws, playerInfo> }
const rooms = new Map();

// ── 玩家自訂名稱清理／驗證 ──────────────────────────────
// name 一律由 client 端 JOIN 封包傳入，但 client 可被繞過（改前端程式碼或直接送封包），
// 所以真正的驗證必須在這裡（server 端）做，不能只信任前端已經檢查過。
// 1) 移除控制字元與 HTML 特殊字元，避免這個名稱之後被其他 client 端當 innerHTML 插入時
//    造成 XSS（存進 room 後會廣播給全房間所有人，等於是儲存型 XSS + 自動群發）。
// 2) 限制長度，避免超長字串塞爆大廳版面或封包。
// 3) 簡單黑名單過濾明顯不雅字詞（可依實際使用情況擴充這份清單）。
const PLAYER_NAME_MAX_LEN = 10;
const PLAYER_NAME_BLOCKLIST = ['幹你', '肏你', '3小', '三小', '白痴', '智障', 'fuck', 'shit', 'bitch', 'sb', 'nmsl'];
function sanitizePlayerName(raw, fallback){
  if(typeof raw !== 'string') return fallback;
  const cleaned = raw
    .replace(/[\u0000-\u001F\u007F<>&"'`]/g, '')   // 控制字元 + HTML/屬性注入常用符號
    .trim()
    .slice(0, PLAYER_NAME_MAX_LEN);
  if(!cleaned) return fallback;   // 空字串／全是被濾掉的字元 → 退回預設「玩家N」
  const lower = cleaned.toLowerCase();
  if(PLAYER_NAME_BLOCKLIST.some(w => lower.includes(w.toLowerCase()))) return fallback;
  return cleaned;
}

// ── 玩家改名：每位玩家 1 秒冷卻，冷卻中只保留最新名稱、冷卻結束補送一次 ──
// 避免惡意或異常 client 狂送改名封包，造成「1 人 × 全房廣播」的放大流量。
const RENAME_COOLDOWN_MS = 1000;
function applyRename(room, player, roomID){
  if(room.gameStarted) return;                                    // 開局後名稱固定
  if(!Array.from(room.players.values()).includes(player)) return; // 已離線的人不再廣播
  const fallbackName = player.role === 'SPECTATOR' ? `觀察者${player.playerID}` : `玩家${player.playerID}`;
  const newName = sanitizePlayerName(player._pendingName, fallbackName);
  player._lastRenameAt = Date.now();
  if(newName === player.name) return;                             // 沒變就不廣播
  player.name = newName;
  broadcastAll(room, {
    type: 'PLAYER_RENAME',
    roomID,
    payload: { playerID: player.playerID, name: newName },
  });
}

// ── 陣營（team）驗證：只接受 'RED' / 'BLUE'，其餘一律視為未選定（null）──
// 原本任何欄位都直接信任 client 送來的字串，GAME_START 檢查 20 點編制上限時是用
// teamPtsCheck[p.team] 累加（見下方 GAME_START handler），如果 team 是伺服器沒預期
// 過的怪字串，那筆累加會直接被跳過——等於故意送一個亂七八糟的 team 值，就能讓自己
// 的點數完全不被計入上限檢查，繞過編制點數限制。統一收斂成這個函式後，team 永遠
// 只會是 'RED'、'BLUE' 或 null 三種值，這個漏洞就不成立了。
function sanitizeTeam(raw){
  return (raw === 'RED' || raw === 'BLUE') ? raw : null;
}

// ── 危險物件 key 防護：uid 被拿來直接當 room.units 的屬性名稱使用
//    （例如 currentRoom.units[uid] = {...}），如果 uid 剛好是 '__proto__' 這種
//    JS 內建的特殊屬性名，會讓後續的屬性賦值變成竄改 Object.prototype 本身
//    ——這不是竄改單一房間的資料，而是污染整個 Node process 裡「所有」物件的
//    原型，會讓伺服器上所有房間、所有玩家的資料都出現無法預期的欄位/行為，
//    是比單純的房間資料錯亂嚴重得多的問題。凡是把 client 傳來的字串當成
//    物件 key 使用之前，一律先過這一關。
const _UNSAFE_OBJECT_KEYS = new Set(['__proto__', 'constructor', 'prototype']);
function isSafeUnitID(uid){
  return typeof uid === 'string' && uid.length > 0 && !_UNSAFE_OBJECT_KEYS.has(uid);
}


const HEX_DIRS = [{q:1,r:0},{q:1,r:-1},{q:0,r:-1},{q:-1,r:0},{q:-1,r:1},{q:0,r:1}];

// ── 檢查房間內是否已有其他單位佔用該座標 ───────────────
function isCellOccupiedByOther(room, q, r, excludeUID){
  if(!room.units) return false;
  for(const uid in room.units){
    if(uid === excludeUID) continue;
    const u = room.units[uid];
    if(u.q === q && u.r === r) return true;
  }
  return false;
}

// ── 同步房間單位快取的 HP，陣亡（hp<=0）就直接從快取移除 ──────────
// 原因：currentRoom.units 是 REQUEST_UNITS（斷線重連／晚加入補課）用的權威快取，
// 但 ATTACK_RESULT / RANGED_ATTACK_RESULT / UNIT_HP_SYNC 過去只會 broadcast 封包，
// 從不更新這份快取，導致已經在雙方畫面上死亡的單位，只要之後有人觸發 REQUEST_UNITS
// 補課，就會被當成「還活著」的 UNIT_SPAWN 重新送出、在對方畫面上復活並卡住移動判定。
function _syncUnitHPInRoom(room, uid, hp){
  if(!room || !room.units || !isSafeUnitID(uid) || hp == null) return;
  if(hp <= 0){
    delete room.units[uid];
  } else if(room.units[uid]){
    room.units[uid].hp = hp;
  }
}

// ── 出生點碰撞解決：若座標已被佔用，以同心環方式向外搜尋最近的空格 ──
// （伺服器不持有地形資料，僅避免「兩個單位疊在同一格」；地形合法性已由
//   用戶端在選擇出生點/放置部隊時檢查過，這裡只做最後一道保險）
function resolveSpawnCollision(room, q, r, excludeUID){
  if(!isCellOccupiedByOther(room, q, r, excludeUID)) return { q, r, relocated:false };

  for(let radius = 1; radius <= 8; radius++){
    // 從第 radius 圈的其中一個角開始，沿六個邊走一圈
    let cq = q + HEX_DIRS[4].q * radius;
    let cr = r + HEX_DIRS[4].r * radius;
    for(let side = 0; side < 6; side++){
      for(let step = 0; step < radius; step++){
        if(!isCellOccupiedByOther(room, cq, cr, excludeUID)){
          return { q: cq, r: cr, relocated:true };
        }
        cq += HEX_DIRS[side].q;
        cr += HEX_DIRS[side].r;
      }
    }
  }
  // 極端擁擠狀況：找不到空格就維持原位置（機率極低）
  return { q, r, relocated:false };
}

const wss = new WebSocketServer({
  port: PORT,
  // 安全性：單一封包最大 256KB，避免惡意或異常客戶端傳超大 frame 塞爆記憶體
  maxPayload: 256 * 1024,
});
console.log(`[Server] HexCiv WS Server 啟動，監聽 port ${PORT}`);

// ── 全域錯誤防護：避免單一封包處理時的例外把整個伺服器程序拖垮，
//    導致「一個人手滑送出格式怪異的封包 → 全部 4 個人一起斷線」──
process.on('uncaughtException', (err) => {
  console.error('[FATAL] 未攔截例外（伺服器仍繼續運作）:', err);
});
process.on('unhandledRejection', (reason) => {
  console.error('[FATAL] 未攔截 Promise rejection（伺服器仍繼續運作）:', reason);
});
wss.on('error', (err) => {
  console.error('[WSS Error]', err);
});

// ── 取得或建立房間 ──────────────────────────────────
function getOrCreateRoom(roomID) {
  if (!rooms.has(roomID)) {
    const room = { players: new Map() };
    rooms.set(roomID, room);
    console.log(`[Room] 建立新房間：${roomID}`);
    _startReplayLog(room, roomID);
  }
  return rooms.get(roomID);
}

// ── 開始紀錄：房間建立時初始化記憶體陣列（不落地磁碟）──────
function _startReplayLog(room, roomID){
  room.replayStartTime = Date.now();
  room.replayEvents    = [];   // { t, type, fromPID, payload }[]
  console.log(`[Replay] 房間 ${roomID} 開始紀錄（記憶體模式）`);
}

// ── 寫入一筆回放事件（t = 距房間建立的毫秒數，方便重建時間軸）──
function logReplayEvent(room, type, payload, fromPID){
  if(!room || !room.replayEvents) return;
  let str;
  try {
    str = JSON.stringify({
      t:       Date.now() - room.replayStartTime,
      type,
      fromPID: fromPID ?? null,
      payload: payload ?? null,
    });
  } catch(e) { return; }   // 無法序列化的事件直接略過，不影響遊戲
  room.replayEvents.push(str);
  // 超過上限（加一批緩衝）才一次丟掉最舊的一批，避免吃光記憶體
  if(room.replayEvents.length > MAX_REPLAY_EVENTS + REPLAY_TRIM_BATCH){
    room.replayEvents.splice(0, room.replayEvents.length - MAX_REPLAY_EVENTS);
  }
}

// ── 房間結束時釋放記憶體（沒有人下載走的紀錄就跟著房間一起消失）──
function _closeReplayLog(room){
  if(room) room.replayEvents = null;
}

// ── 批次廣播佇列：短時間內（BATCH_INTERVAL_MS）同一個連線要收到的多筆封包，
//    合併成一個 BATCH 訊息一次送出，減少高併發時 send() 的呼叫次數（降低 CPU 負擔）。
//    注意：合併的只是「傳輸」，每一筆事件的內容與順序完全不變，
//    客戶端收到 BATCH 後會依序逐筆重播，行為跟原本逐筆即時發送一致。
const BATCH_INTERVAL_MS = 100;
const _pendingBatches = new Map(); // ws → 待送出的封包陣列（依加入順序）

function _enqueue(ws, packet){
  let q = _pendingBatches.get(ws);
  if(!q){ q = []; _pendingBatches.set(ws, q); }
  q.push(packet);
}

setInterval(() => {
  if(_pendingBatches.size === 0) return;
  for(const [ws, packets] of _pendingBatches){
    // ⚠ 修正（記憶體洩漏 bug）：ws.send() 若丟例外（連線異常、訊號不穩等），
    //    會中斷這個 for 迴圈，導致下面的 _pendingBatches.clear() 永遠執行不到。
    //    佇列就會每 100ms 持續疊加、永不清空，記憶體與 CPU 開銷會不斷暴增，
    //    最終把伺服器記憶體吃到 OOM 崩潰。用 try/catch 隔離單一連線的失敗，
    //    確保 clear() 一定會在這一輪跑完後執行。
    try {
      if(packets.length && ws.readyState === 1){
        // 只有一筆時直接送原始封包，省掉客戶端多拆一層 BATCH 的開銷
        const out = packets.length === 1
          ? packets[0]
          : { type: 'BATCH', payload: { events: packets } };
        ws.send(JSON.stringify(out));
      }
    } catch(err) {
      console.error(`[Batch] 傳送失敗，捨棄該連線待送封包（${packets.length} 筆）:`, err.message);
    }
  }
  _pendingBatches.clear();
}, BATCH_INTERVAL_MS);

// ── 記憶體/佇列診斷：每 30 秒印一次，方便日後追蹤是否又有佇列卡住不清空 ──
setInterval(() => {
  const mem = process.memoryUsage();
  let pendingTotal = 0;
  for(const packets of _pendingBatches.values()) pendingTotal += packets.length;
  console.log(`[Memory] heapUsed=${(mem.heapUsed/1048576).toFixed(1)}MB, rss=${(mem.rss/1048576).toFixed(1)}MB, pendingBatches=${_pendingBatches.size}個連線/共${pendingTotal}筆待送, rooms=${rooms.size}`);
}, 30000);

// ── 廣播給同房間所有人（可排除某個連線）──────────────
function broadcast(room, packet, excludeWs = null) {
  for (const [ws] of room.players) {
    if (ws !== excludeWs && ws.readyState === 1) {
      _enqueue(ws, packet);
    }
  }
}

// ── 廣播給同房間所有人（含自己）────────────────────
function broadcastAll(room, packet) {
  broadcast(room, packet, null);
}

// ── 只廣播給「同隊」的人（用於彈藥/油料/糧食/士氣等後勤機密數據，
//    這些數字設計上就不該讓敵方看到，跟 hp/位置這種戰場公開資訊不一樣）──
function broadcastToTeam(room, packet, team, excludeWs = null) {
  for (const [ws, p] of room.players) {
    if (ws !== excludeWs && p.team === team && ws.readyState === 1) {
      _enqueue(ws, packet);
    }
  }
}

// ── 全員部署完成（或逾時強制）時呼叫：正式啟動回合計時器，並廣播 ALL_DEPLOYED
//    讓前端解鎖操作。forced=true 代表是 90 秒安全網觸發，不是全員真的按了完成。──
function _releaseAllDeployedBarrier(room, roomID, forced){
  if(room.deployBarrierHandle){ clearTimeout(room.deployBarrierHandle); room.deployBarrierHandle = null; }
  startTurnTimer(room, roomID);
  const deployedCount = Object.keys(room.deployedPlayers || {}).length;
  const totalCount = Array.from(room.players.values()).filter(p => p.role !== 'SPECTATOR').length;
  broadcastAll(room, {
    type: 'ALL_DEPLOYED',
    roomID,
    payload: {
      activeTeam:    room.activeTeam,
      forced:        !!forced,
      deployedCount,
      totalCount,
      deadline:      room.turnDeadline,
      limitSeconds:  TURN_TIME_LIMIT_SECONDS,
    }
  });
}

// ══════════════════════════════════════════════════════
// § IGO-UGO 回合制：紅軍先動、藍軍後動，雙方輪流交替
// ══════════════════════════════════════════════════════

// ── 清除該房間目前掛著的回合限時計時器 ──────────────
function clearTurnTimer(room){
  if(room.turnTimerHandle){
    clearTimeout(room.turnTimerHandle);
    room.turnTimerHandle = null;
  }
}

// ── 啟動新一段陣營回合的限時倒數（時間到 → 強制推進）──
function startTurnTimer(room, roomID){
  clearTurnTimer(room);
  room.turnDeadline = Date.now() + TURN_TIME_LIMIT_SECONDS * 1000;
  room.turnTimerHandle = setTimeout(() => {
    console.log(`[Turn] 房間 ${roomID}：${room.activeTeam} 陣營 ${TURN_TIME_LIMIT_SECONDS} 秒時間到，強制結束回合`);
    advanceToNextTeam(room, roomID, true);
  }, TURN_TIME_LIMIT_SECONDS * 1000);
}

// ══════════════════════════════════════════════════════
// § 控制點：伺服器依「單位位置快取」在每整回合結束時統一結算
//   （戰爭迷霧下各端看不到全部敵軍，必須由伺服器算才不會各算各的）
// ══════════════════════════════════════════════════════
const CP_WIN_SCORE   = 25;   // 先到 25 分勝利
const CP_WIN_MARGIN  = 5;    // 到 25 分後還要領先對方至少 5 分才算勝利
const CP_LAST_ROUND  = 40;   // 第 40 回合結算後，分數領先者勝（同分則延長）
const CP_RADIUS      = 1;    // 控制點周圍 1 格內
const CP_COUNT_TYPES = new Set(['INFANTRY','MECH_INFANTRY','TANK']); // 只有戰鬥單位能佔領

function _hexDist(q1,r1,q2,r2){
  return Math.max(Math.abs(q1-q2), Math.abs(r1-r2), Math.abs((-q1-r1)-(-q2-r2)));
}

function _cpPublicState(room){
  if(!room.cp) return null;
  return { points: room.cp.points, scores: room.cp.scores, owners: room.cp.owners, winScore: CP_WIN_SCORE, lastRound: CP_LAST_ROUND, winMargin: CP_WIN_MARGIN };
}

// 結算一整回合；回傳 { winner|null }
function settleControlPoints(room, roomID, roundJustEnded){
  const cp = room.cp;
  if(!cp || !cp.points.length) return null;
  const units = room.units || {};
  for(let i = 0; i < cp.points.length; i++){
    const pt = cp.points[i];
    let red = false, blue = false;
    for(const uid in units){
      const u = units[uid];
      if(!u || !CP_COUNT_TYPES.has(u.typeID) || !(u.hp > 0 || u.hp == null)) continue;
      if(_hexDist(u.q, u.r, pt.q, pt.r) > CP_RADIUS) continue;
      if(u.team === 'RED') red = true; else if(u.team === 'BLUE') blue = true;
    }
    // 只有一方在場才佔領；雙方都在（爭奪中）或沒人在 → 中立
    cp.owners[i] = (red && !blue) ? 'RED' : (blue && !red) ? 'BLUE' : null;
    if(cp.owners[i]) cp.scores[cp.owners[i]]++;
  }
  const r = cp.scores.RED, b = cp.scores.BLUE;
  let winner = null;
  if((r >= CP_WIN_SCORE || b >= CP_WIN_SCORE) && Math.abs(r - b) >= CP_WIN_MARGIN){
    winner = r > b ? 'RED' : 'BLUE';
  } else if(roundJustEnded >= CP_LAST_ROUND && r !== b){
    winner = r > b ? 'RED' : 'BLUE';   // 第 40 回合保底：領先者勝，同分延長
  }
  console.log(`[CP] 房間 ${roomID} 第 ${roundJustEnded} 回合結算：紅 ${r} / 藍 ${b}，持有=${JSON.stringify(cp.owners)}${winner ? '，勝者=' + winner : ''}`);
  return winner;
}

// ── 換下一個陣營行動；藍軍動完才代表一整回合結束，turnCount 才 +1 ──
function advanceToNextTeam(room, roomID, forced){
  clearTurnTimer(room);
  room.endedPlayers = new Set();

  const finishedTeam = room.activeTeam || 'RED';
  room.activeTeam = (finishedTeam === 'RED') ? 'BLUE' : 'RED';
  let cpWinner = null;
  if(finishedTeam === 'BLUE'){
    const endedRound = room.turnCount || 1;
    room.turnCount = endedRound + 1;
    try{ cpWinner = settleControlPoints(room, roomID, endedRound); }catch(e){ console.warn('[CP] 結算失敗', e); }
  }

  console.log(`[Turn] 房間 ${roomID}：${finishedTeam} → ${room.activeTeam} 行動${forced ? '（強制推進）' : ''}，目前第 ${room.turnCount || 1} 回合`);
  logReplayEvent(room, 'TURN_ADVANCE', {
    turnCount:  room.turnCount || 1,
    activeTeam: room.activeTeam,
    forced:     !!forced,
  }, null);

  startTurnTimer(room, roomID);

  broadcastAll(room, {
    type: 'TURN_ADVANCE',
    roomID,
    payload: {
      turnCount:    room.turnCount || 1,
      activeTeam:   room.activeTeam,
      forced:       !!forced,
      deadline:     room.turnDeadline,
      limitSeconds: TURN_TIME_LIMIT_SECONDS,
      cp:           _cpPublicState(room),
    }
  });

  if(cpWinner && !room.cpGameOverSent){
    room.cpGameOverSent = true;
    const details = { scores: { ...room.cp.scores }, turnCount: room.turnCount - 1 };
    console.log(`[GameOver] 房間 ${roomID} 控制點勝利：${cpWinner}`);
    logReplayEvent(room, 'GAME_OVER', { winningTeam: cpWinner, reason: 'CONTROL_POINT', details }, null);
    broadcastAll(room, { type:'GAME_OVER', roomID, payload:{ winningTeam: cpWinner, reason:'CONTROL_POINT', details } });
  }
}

// ── 判斷某玩家目前是否輪到他的陣營行動（room.activeTeam 未設定時視為不限制，相容單機/舊房間）──
function isActiveTeamPlayer(room, player){
  return !room.activeTeam || !player.team || player.team === room.activeTeam;
}

// ══════════════════════════════════════════════════════
// 主連線處理
// ══════════════════════════════════════════════════════
wss.on('connection', function (ws) {
  let currentRoom   = null;
  let currentPlayer = null;
  let _adminFails   = 0;   // 管理員密碼輸錯次數，5 次就斷線

  console.log(`[Connect] 新連線，目前總連線數：${wss.clients.size}`);

  // ── 收到封包 ───────────────────────────────────────
  // ── 防洪水保護（token bucket）──
  // ⚠ 修正（8人測試發現的問題）：原本不分封包種類，一律計入同一個額度，
  //    導致真正的戰鬥高峰（多人同時攻擊、連續下指令）把額度耗盡時，
  //    連 ATTACK_RESULT / UNIT_DEATH_SYNC 這種「絕對不能遺失」的狀態同步封包
  //    都被一起丟棄——這很可能就是「有時候敵方沒看到單位陣亡消失」的成因之一
  //    （不是純client bug，是伺服器把封包吃掉了，對方根本沒收到）。
  //    改成：遊戲邏輯已知的正常操作封包一律放行、不消耗額度；只針對真正有
  //    「單一動作可能被瘋狂連續觸發」風險的封包種類（目前只有 INTEL_SYNC，
  //    畫戰術標註可能因為拖曳觸發密集事件）以及任何「不認得的封包種類」
  //    （型別打錯字、惡意封包）才會被限流。這樣真正重要的戰鬥/回合狀態封包
  //    永遠不會被誤丟，限流只保留給真正有洪水風險或可疑的封包。
  const _KNOWN_PACKET_TYPES = new Set([
    'GET_ROOMS','CREATE_ROOM','JOIN',
    'MAP_INIT','ROLE_CHANGE','TEAM_LOADOUT_UPDATE','PLAYER_READY','PLAYER_UNREADY','PLAYER_DEPLOYED','MATCH_STATS_REVEAL',
    'STARTING_VALUE_SYNC','GAME_OVER','GAME_START','UNIT_SPAWN','UNIT_MOVE',
    'REQUEST_UNITS','EXPORT_REPLAY','ATTACK_RESULT','RANGED_ATTACK_RESULT',
    'PSY_SHELL_RESULT','PSYOPS_BROADCAST_RESULT','UNIT_SUPPLY_SYNC',
    'MINE_PLACE','MINE_DEFUSE','TOWN_EVENT_SYNC','TURN_UPKEEP_SYNC',
    'KILL_TALLY_SYNC','UNIT_DEATH_SYNC','UNIT_HP_SYNC','DEPOT_SYNC',
    'DEPOT_REMOVE','REQUEST_DEPOTS','SUPPLY_CRATE_SYNC','SUPPLY_CRATE_REMOVE',
    'REQUEST_CRATES','REQUEST_LOADOUTS','REFUGEE_EVENT','MOB_EVENT','REQUEST_MOBS','REQUEST_REFUGEES','LOGISTICS_SNAPSHOT','END_TURN','DEV_SKIP_TURN','KICK_PLAYER','ADMIN_KICK','ADMIN_CLAIM_HOST','ZONE_CAST','FORT_SYNC','PERSONAL_STATS','COMM_STATION','ELECTRONIC_RECON','CP_SET',
    'CHIEF_CLAIM','CHIEF_ACTION','MAP_SELECT',
  ]);
  const _THROTTLED_PACKET_TYPES = new Set(['INTEL_SYNC', 'PLAYER_RENAME', 'ROLE_CHANGE', 'CHIEF_CLAIM', 'CHIEF_ACTION']); // 已知但仍有洪水風險，照樣限流

  let _msgTokens = 60;      // 起始額度
  const _MSG_TOKEN_MAX = 60;
  const _MSG_REFILL_PER_SEC = 40; // 每秒補回 40 點額度：留給正常密集操作（連續下單位指令、拖曳標註）更多緩衝，仍能擋住真正異常的洪水（如每秒數百筆）
  let _lastRefill = Date.now();

  ws.on('message', function (raw) {
    let packet;
    try { packet = JSON.parse(raw); }
    catch (e) { console.warn('[Server] 無法解析封包'); return; }

    const needsThrottle = _THROTTLED_PACKET_TYPES.has(packet.type) || !_KNOWN_PACKET_TYPES.has(packet.type);
    if(needsThrottle){
      const now = Date.now();
      _msgTokens = Math.min(_MSG_TOKEN_MAX, _msgTokens + ((now - _lastRefill) / 1000) * _MSG_REFILL_PER_SEC);
      _lastRefill = now;
      if(_msgTokens < 1){
        console.warn(`[RateLimit] 玩家${currentPlayer?.playerID ?? '?'} 封包（${packet.type}）頻率超限，丟棄本次封包`);
        return;
      }
      _msgTokens -= 1;
    }
    try {
      _handleMessage(packet);
    } catch (err) {
      // ⚠ 保險網：任何一個封包處理時沒被預期到的例外，都只記錄、不讓整個
      //    Node 程序當掉——否則會像之前那樣，一個人的怪封包害全房間 4 個人一起斷線。
      console.error('[Server] 處理封包時發生未預期例外（已忽略，伺服器繼續運作）:', err);
    }
  });

  function _handleMessage(packet){
    const { type, roomID, payload } = packet;

    // ── 查詢類封包（不需要加入房間）────────────────────
    if(type === 'GET_ROOMS' || type === 'CREATE_ROOM'){
      if(type === 'GET_ROOMS'){
        const roomList = [];
        for(const [rid, r] of rooms){
          roomList.push({
            roomID:      rid,
            playerCount: Array.from(r.players.values()).filter(p => p.role !== 'SPECTATOR').length,
            maxPlayers:  roomCap(r),
            started:     r.gameStarted || false,
          });
        }
        ws.send(JSON.stringify({ type: 'ROOMS_LIST', payload: { rooms: roomList } }));
      } else {
        let newRoomID;
        do {
          newRoomID = 'room' + String(Date.now()).slice(-6) + Math.floor(Math.random() * 36 * 36).toString(36).padStart(2, '0');
        } while(rooms.has(newRoomID));
        ws.send(JSON.stringify({ type: 'ROOM_CREATED', payload: { roomID: newRoomID } }));
      }
      return;
    }

    // ── JOIN：加入房間（支援 rejoinToken 斷線重連，保留原本的 PID）──
    if (type === 'JOIN') {
      if (!roomID) { ws.send(JSON.stringify({ type: 'ERROR', payload: { msg: '缺少 roomID' } })); return; }

      const room = getOrCreateRoom(roomID);
      if(!room.playersByToken) room.playersByToken = new Map();

      const rejoinToken = payload?.rejoinToken || null;

      // 被踢過的身份不能再用同一個 token 回到這個房間
      if(rejoinToken && room.bannedTokens && room.bannedTokens.has(rejoinToken)){
        ws.send(JSON.stringify({ type: 'ERROR', payload: { msg: '你已被踢出此房間，無法再加入' } }));
        ws.close();
        return;
      }
      let assignedPID;
      let isReconnect = false;

      if(rejoinToken && room.playersByToken.has(rejoinToken)){
        // ── 重連：沿用先前的玩家身份（PID/隊伍/名稱），單位所有權才能接得回去 ──
        currentPlayer = room.playersByToken.get(rejoinToken);
        assignedPID   = currentPlayer.playerID;
        isReconnect   = true;
        // 地方首長全房只能有 1 位：重連時若已有別人當了首長，本人降回一般觀察者
        if(currentPlayer.isChief){
          for(const [, p] of room.players){
            if(p !== currentPlayer && p.isChief){ currentPlayer.isChief = false; break; }
          }
        }

        // 若還有殘留的舊連線掛著同一個玩家身份（例如分頁沒關乾淨），強制斷開避免雙重連線
        for(const [oldWs, p] of room.players){
          if(p === currentPlayer && oldWs !== ws){
            try{ oldWs.close(); }catch(e){}
            room.players.delete(oldWs);
          }
        }
        // 開局前重連：這次明確選的身份（觀察者／玩家）和舊身份不同，就照這次的選擇切換。
        // 例：之前以玩家身份進過同一房間（瀏覽器還留著舊 token），這次勾了「以觀察者身份加入」，
        // 過去會被沿用成玩家，沒選陣營也沒準備，開局就被踢出。
        if(!room.gameStarted && (payload?.role === 'SPECTATOR' || payload?.role === 'PLAYER')
           && payload.role !== (currentPlayer.role || 'PLAYER')){
          const others = Array.from(room.players.values()).filter(p => p !== currentPlayer);
          if(payload.role === 'SPECTATOR'){
            if(others.filter(p => p.role === 'SPECTATOR').length < MAX_SPECTATORS){
              currentPlayer.role = 'SPECTATOR';
              currentPlayer.team = null;
              currentPlayer.pts  = 0;
              if(room.readyPlayers) delete room.readyPlayers[currentPlayer.playerID];
            }
          } else if(others.filter(p => p.role !== 'SPECTATOR').length < roomCap(room)){
            currentPlayer.role = 'PLAYER';
          }
        }
        if(payload?.team && currentPlayer.role !== 'SPECTATOR'){
          const reqTeam = sanitizeTeam(payload.team);
          if(reqTeam) currentPlayer.team = reqTeam;
          else console.warn(`[Security] 玩家${currentPlayer.playerID} 重連時送出不合法的 team 值（${JSON.stringify(payload.team)}），已忽略`);
        }
      } else {
        const wantsSpectator = payload?.role === 'SPECTATOR';

        if(wantsSpectator){
          // 觀察者走獨立名額，不占用玩家的 40 人上限
          const specCount = Array.from(room.players.values()).filter(p => p.role === 'SPECTATOR').length;
          if(specCount >= MAX_SPECTATORS){
            ws.send(JSON.stringify({ type: 'ERROR', payload: { msg: `觀察者名額已滿（上限 ${MAX_SPECTATORS} 人）` } }));
            ws.close();
            return;
          }
        } else {
          const playerCount = Array.from(room.players.values()).filter(p => p.role !== 'SPECTATOR').length;
          if (playerCount >= roomCap(room)) {
            ws.send(JSON.stringify({ type: 'ERROR', payload: { msg: `房間已滿（${roomCap(room)}人）` } }));
            ws.close();
            return;
          }
        }
        // 伺服器分配唯一 playerID（房間內從 1 開始遞增，觀察者也算在內方便識別，但不佔玩家名額）
        if(!room.nextPID) room.nextPID = 1;
        assignedPID   = room.nextPID++;
        // 第一個加入者（不分玩家／觀察者）就是房主
        if(!room.hostPID) room.hostPID = assignedPID;
        currentPlayer = {
          playerID: assignedPID,
          team:     wantsSpectator ? null : sanitizeTeam(payload?.team),
          name:     sanitizePlayerName(payload?.name, wantsSpectator ? `觀察者${assignedPID}` : `玩家${assignedPID}`),
          role:     wantsSpectator ? 'SPECTATOR' : 'PLAYER',
        };
        if(rejoinToken){
          currentPlayer.token = rejoinToken;
          room.playersByToken.set(rejoinToken, currentPlayer);
        }
      }

      currentRoom = room;
      room.players.set(ws, currentPlayer);
      if(room.hostPID === currentPlayer.playerID && room._hostTimer){
        clearTimeout(room._hostTimer); room._hostTimer = null;   // 房主及時回來，取消轉移
      }

      const livePlayerCount = Array.from(room.players.values()).filter(p => p.role !== 'SPECTATOR').length;
      const liveSpecCount   = room.players.size - livePlayerCount;

      console.log(`[Join] ${currentPlayer.name} ${isReconnect ? '重新連線' : '加入'}房間 ${roomID}（${currentPlayer.role || 'PLAYER'}），目前 ${livePlayerCount} 玩家 + ${liveSpecCount} 觀察者`);
      logReplayEvent(room, isReconnect ? 'PLAYER_RECONNECTED' : 'PLAYER_JOINED',
        { playerID: assignedPID, name: currentPlayer.name, team: currentPlayer.team, role: currentPlayer.role }, assignedPID);

      // 回應加入成功（含房間內現有玩家清單）
      const existingPlayers = [];
      for(const [, p] of room.players){
        if(p !== currentPlayer) existingPlayers.push({ playerID: p.playerID, team: p.team, name: p.name, role: p.role || 'PLAYER', isChief: !!p.isChief });
      }
      ws.send(JSON.stringify({
        type: 'JOIN_ACK',
        roomID,
        payload: {
          playerCount:     livePlayerCount,
          spectatorCount:  liveSpecCount,
          playerID:        assignedPID,
          hostPID:         room.hostPID || 1,
          zones:           room.zones || [],
          forts:           Object.entries(room.forts || {}).map(([k,l]) => { const [q,r] = k.split(',').map(Number); return { q, r, level: l }; }),
          // 通信站：只給同隊（觀察者看全部），敵方電腦完全拿不到
          commStations:    Object.values(room.commStations || {}).filter(s => currentPlayer.role === 'SPECTATOR' || s.team === currentPlayer.team),
          startingCombatValue: room.startingCombatValue || null,
          name:            currentPlayer.name,
          role:            currentPlayer.role || 'PLAYER',
          isChief:         !!currentPlayer.isChief,
          existingPlayers: existingPlayers,
          mapConfig:       room.mapConfig || null,
          lobbyMapType:    room.lobbyMapType || null,
          cp:              _cpPublicState(room),
          reconnected:     isReconnect,
          // ── 斷線重連／晚加入補課用的戰局狀態 ──────────────────────
          // 原本這幾個欄位只有「觀察者晚加入」流程在用（見 client 端
          // _spectatorLateJoin），但 JOIN_ACK 從來沒有真的送過 gameStarted，
          // 那條判斷式其實一直是死碼、永遠不會成立。這裡一併補上，讓
          // 一般玩家（非觀察者）斷線重連、或整頁重新整理後回來，也能用
          // 同一套邏輯還原戰局，不用重新選陣營/編制/出生點。
          gameStarted:         room.gameStarted || false,
          activeTeam:          room.activeTeam || null,
          turnCount:           room.turnCount || 1,
          turnDeadline:        room.turnDeadline || null,
          allDeployedUnlocked: !!room.turnTimerHandle,
          alreadyDeployed:     !!((room.deployedPlayers && room.deployedPlayers[assignedPID]) || (room.spawnedPlayers && room.spawnedPlayers[assignedPID])),
          // 重連時把玩家自己記住的隊伍/編制一起送回去，client 端才不用
          // 再問一次「你是哪一隊、選了什麼兵」——這些資料在斷線期間
          // 一直留在 currentPlayer 物件上（見 TEAM_LOADOUT_UPDATE handler）。
          myTeam:              currentPlayer.team || null,
          myLoadout:           currentPlayer.loadout || null,
          msg:             isReconnect
                              ? `歡迎回來，房間 ${roomID}，目前 ${livePlayerCount} 玩家 + ${liveSpecCount} 觀察者`
                              : `歡迎加入房間 ${roomID}，目前 ${livePlayerCount} 玩家 + ${liveSpecCount} 觀察者`
        }
      }));

      // 重連成功：把這名玩家自己單位的後勤快取（食物/彈藥/油料/人力）回填給他本人，
      // 只送符合他 PID 前綴（例如 "3_"）的單位，不會外流其他玩家的後勤數據
      if(isReconnect && room.unitLogistics){
        const myPrefix = `${assignedPID}_`;
        const myUnits = Object.values(room.unitLogistics).filter(u => String(u.uid).startsWith(myPrefix));
        if(myUnits.length){
          ws.send(JSON.stringify({
            type: 'LOGISTICS_RESYNC',
            roomID,
            payload: { units: myUnits }
          }));
          console.log(`[Reconnect] 回填 ${myUnits.length} 筆後勤快取給玩家${assignedPID}`);
        }
      }

      // 通知同房其他人（沿用既有的 PLAYER_JOINED 類型，client 端本來就是用 playerID 覆蓋、不會重複）
      // 附上 name/role，讓房間人員名單能立刻顯示玩家名稱與身份，不必等對方之後選陣營才知道是誰
      broadcast(room, {
        type: 'PLAYER_JOINED',
        roomID,
        payload: {
          playerID:       currentPlayer.playerID,
          team:           currentPlayer.team,
          name:           currentPlayer.name,
          role:           currentPlayer.role || 'PLAYER',
          playerCount:    livePlayerCount,
          spectatorCount: liveSpecCount,
        }
      }, ws);

      return;
    }

    // ── 其他封包：驗證房間，再廣播 ────────────────────
    if (!currentRoom) {
      ws.send(JSON.stringify({ type: 'ERROR', payload: { msg: '請先 JOIN 房間' } }));
      return;
    }

    // 已被踢出的連線，關閉前送來的封包一律忽略
    if(currentPlayer && currentPlayer._kicked) return;

    // 驗證 roomID 一致（防串房）
    if (roomID && packet.roomID !== getRoomID(currentRoom)) {
      console.warn(`[Security] roomID 不符，丟棄封包`);
      return;
    }

    // ── 觀察者防護：觀察者只能被動看畫面，不能送出任何會改變戰局的封包。
    //    白名單只留「查詢/取用目前狀態」這類唯讀請求，其餘一律擋下 ──
    if(currentPlayer.role === 'SPECTATOR'){
      const SPECTATOR_ALLOWED = new Set(['REQUEST_UNITS', 'REQUEST_DEPOTS', 'REQUEST_CRATES', 'REQUEST_MOBS', 'EXPORT_REPLAY', 'GAME_START', 'PLAYER_RENAME', 'ROLE_CHANGE', 'ADMIN_KICK', 'ADMIN_CLAIM_HOST', 'CHIEF_CLAIM', 'CHIEF_ACTION', 'REQUEST_REFUGEES']);
      // 房主即使是觀察者，也可以送 GAME_OVER（提前結束對局）；其他觀察者不行
      const hostSpectatorOK = (currentPlayer.playerID === currentRoom.hostPID) && (type === 'GAME_OVER' || type === 'STARTING_VALUE_SYNC' || type === 'MATCH_STATS_REVEAL' || type === 'MAP_SELECT');
      if(!SPECTATOR_ALLOWED.has(type) && !hostSpectatorOK){
        console.warn(`[Spectator] 觀察者${currentPlayer.playerID} 嘗試送出 ${type}，已擋下`);
        ws.send(JSON.stringify({ type: 'ERROR', payload: { msg: '觀察者僅能觀看，無法操作遊戲' } }));
        return;
      }
    }

    // 以下封包全部轉發給同房其他人
    switch (type) {
      // ── 房主在大廳選地圖：決定房間人數上限，並同步給全房 ──
      case 'MAP_SELECT': {
        if(currentRoom.gameStarted || currentPlayer.playerID !== currentRoom.hostPID) break;
        const mt = packet.payload?.mapType;
        if(typeof mt !== 'string' || mt.length > 30) break;
        currentRoom.lobbyMapType = mt;
        broadcast(currentRoom, { type:'MAP_SELECT', roomID, payload:{ mapType: mt } }, ws);
        break;
      }

     case 'MAP_INIT':
        currentRoom.mapConfig = packet.payload;
        broadcast(currentRoom, packet, ws);
        logReplayEvent(currentRoom, 'MAP_INIT', packet.payload, currentPlayer.playerID);
        console.log(`[Map] 房間 ${roomID} 地圖設定：種子=${packet.payload?.seed}, 類型=${packet.payload?.mapType}`);
        break;

      // ── 房主踢人：僅限遊戲開始前，不能踢自己（房主 PID=1）──
      case 'KICK_PLAYER': {
        if(currentPlayer.playerID !== currentRoom.hostPID){
          ws.send(JSON.stringify({ type:'ERROR', payload:{ msg:'只有房主可以踢人' } }));
          break;
        }
        if(currentRoom.gameStarted){
          ws.send(JSON.stringify({ type:'ERROR', payload:{ msg:'遊戲已開始，無法踢人' } }));
          break;
        }
        const kTargetPID = Number(packet.payload?.targetPID);
        if(!Number.isInteger(kTargetPID) || kTargetPID === currentRoom.hostPID){
          ws.send(JSON.stringify({ type:'ERROR', payload:{ msg:'無法踢除此對象' } }));
          break;
        }
        const kTarget = findRoomPlayerByPID(currentRoom, kTargetPID);
        if(!kTarget) break;
        kickPlayer(currentRoom, roomID, kTarget[0], kTarget[1], 'HOST_KICK');
        break;
      }

      // ── 管理員接手房主：知道 ADMIN_KEY 的人（可為觀察者）可成為房主，
      //    取得提早結束／下載回放／開始遊戲／踢人等房主權限 ──
      case 'ADMIN_CLAIM_HOST': {
        if(!ADMIN_KEY){
          ws.send(JSON.stringify({ type:'ERROR', payload:{ msg:'伺服器尚未設定管理員密碼（ADMIN_KEY）' } }));
          break;
        }
        if(!isValidAdminKey(packet.payload?.key)){
          _adminFails++;
          console.warn(`[Security] 玩家${currentPlayer.playerID} 接手房主密碼錯誤（第 ${_adminFails} 次）`);
          ws.send(JSON.stringify({ type:'ERROR', payload:{ msg:'管理員密碼錯誤' } }));
          if(_adminFails >= 5) ws.close();
          break;
        }
        if(currentRoom.hostPID === currentPlayer.playerID){
          ws.send(JSON.stringify({ type:'ERROR', payload:{ msg:'你已經是房主' } }));
          break;
        }
        setRoomHost(currentRoom, roomID, currentPlayer.playerID, 'ADMIN_CLAIM');
        break;
      }

      // ── 管理員踢人：不必是房主，只要知道 ADMIN_KEY（可用觀察者身分進房後操作）──
      case 'ADMIN_KICK': {
        if(!ADMIN_KEY){
          ws.send(JSON.stringify({ type:'ERROR', payload:{ msg:'伺服器尚未設定管理員密碼（ADMIN_KEY）' } }));
          break;
        }
        if(!isValidAdminKey(packet.payload?.key)){
          _adminFails++;
          console.warn(`[Security] 玩家${currentPlayer.playerID} 管理員密碼錯誤（第 ${_adminFails} 次）`);
          ws.send(JSON.stringify({ type:'ERROR', payload:{ msg:'管理員密碼錯誤' } }));
          if(_adminFails >= 5) ws.close();
          break;
        }
        if(currentRoom.gameStarted){
          ws.send(JSON.stringify({ type:'ERROR', payload:{ msg:'遊戲已開始，無法踢人' } }));
          break;
        }
        const aTargetPID = Number(packet.payload?.targetPID);
        if(!Number.isInteger(aTargetPID) || aTargetPID === currentRoom.hostPID || aTargetPID === currentPlayer.playerID){
          ws.send(JSON.stringify({ type:'ERROR', payload:{ msg:'無法踢除此對象（房主與自己不可踢）' } }));
          break;
        }
        const aTarget = findRoomPlayerByPID(currentRoom, aTargetPID);
        if(!aTarget) break;
        kickPlayer(currentRoom, roomID, aTarget[0], aTarget[1], 'ADMIN_KICK');
        break;
      }

      // ── 玩家改名：遊戲開始前隨時可改、可改多次（不必先按準備）──
      // 一樣走 sanitizePlayerName() 驗證，改完廣播給全房（含自己），
      // 大廳名單才能即時看出「誰還沒準備」。
      // 大廳階段切換身份（玩家 ⇄ 觀察者）。開局後不能切換。
      case 'ROLE_CHANGE': {
        if(currentRoom.gameStarted) break;
        const wantRole = packet.payload?.role;
        if(wantRole !== 'SPECTATOR' && wantRole !== 'PLAYER') break;
        if(wantRole === (currentPlayer.role || 'PLAYER')) break;
        const others = Array.from(currentRoom.players.values()).filter(p => p !== currentPlayer);
        if(wantRole === 'SPECTATOR'){
          if(others.filter(p => p.role === 'SPECTATOR').length >= MAX_SPECTATORS){
            ws.send(JSON.stringify({ type:'ERROR', payload:{ msg:`觀察者名額已滿（上限 ${MAX_SPECTATORS} 人）` } }));
            break;
          }
          currentPlayer.role = 'SPECTATOR';
          currentPlayer.team = null;
          currentPlayer.pts  = 0;
          currentPlayer.loadout = null;
          if(currentRoom.readyPlayers) delete currentRoom.readyPlayers[currentPlayer.playerID];
        } else {
          if(others.filter(p => p.role !== 'SPECTATOR').length >= roomCap(currentRoom)){
            ws.send(JSON.stringify({ type:'ERROR', payload:{ msg:'玩家名額已滿，無法切換成玩家' } }));
            break;
          }
          currentPlayer.role = 'PLAYER';
          currentPlayer.isChief = false;
        }
        const _live = Array.from(currentRoom.players.values()).filter(p => p.role !== 'SPECTATOR').length;
        broadcastAll(currentRoom, {
          type: 'ROLE_CHANGED',
          roomID,
          payload: {
            playerID: currentPlayer.playerID, role: currentPlayer.role, team: currentPlayer.team,
            playerCount: _live, spectatorCount: currentRoom.players.size - _live,
          }
        });
        break;
      }

      case 'PLAYER_RENAME': {
        if(currentRoom.gameStarted) break;
        currentPlayer._pendingName = packet.payload?.name;
        const wait = RENAME_COOLDOWN_MS - (Date.now() - (currentPlayer._lastRenameAt || 0));
        if(wait > 0){
          // 冷卻中：只排一個補送計時器，期間的新輸入只會覆蓋 _pendingName
          if(!currentPlayer._renameTimer){
            const _room = currentRoom, _player = currentPlayer, _rid = roomID;
            currentPlayer._renameTimer = setTimeout(()=>{
              _player._renameTimer = null;
              applyRename(_room, _player, _rid);
            }, wait);
          }
          break;
        }
        applyRename(currentRoom, currentPlayer, roomID);
        break;
      }

      case 'TEAM_LOADOUT_UPDATE': {
        const prevTeam     = currentPlayer.team;
        const requestedTeam = packet.payload?.team;
        const newTeam      = sanitizeTeam(requestedTeam);
        // 不合法的 team 值（不是 'RED'/'BLUE'）直接整包忽略，不更新、不廣播——
        // 這正是原本能被拿來繞過 GAME_START 20 點編制上限檢查的漏洞（見 sanitizeTeam 註解）。
        if(requestedTeam != null && !newTeam){
          console.warn(`[Security] 玩家${currentPlayer.playerID} 送出不合法的 team 值（${JSON.stringify(requestedTeam)}），已忽略此 TEAM_LOADOUT_UPDATE 封包`);
          break;
        }
        currentPlayer.team        = newTeam;
        currentPlayer.previewLoad = packet.payload?.loadout;
        currentPlayer.pts         = packet.payload?.pts || 0;
        // 附上發送者 PID 與名稱，讓接收方知道是誰的選角（房間人員名單也能同步更新陣營）
        packet.fromPID  = currentPlayer.playerID;
        packet.fromName = currentPlayer.name;

        // 隱私規則：選角預覽只給「同陣營」隊友看，不轉發給對方陣營或尚未選邊的人，
        // 避免對方看到我方兵種配置、拿去針對性反制。房間人員名單那邊的紅/藍「人數」
        // 統計走另一支獨立的 PLAYER_JOINED/PLAYER_LEFT 訊息，不受此處影響。
        broadcastToTeam(currentRoom, packet, newTeam, ws);

        // 玩家第一次選定這個陣營（剛加入或剛換邊）時，把「目前隊友」已經選好的編制
        // 補發給他，讓他一進來就看得到同隊選了什麼，不用等隊友之後再變動一次才同步
        if(newTeam && newTeam !== prevTeam){
          for(const [otherWs, otherPlayer] of currentRoom.players){
            if(otherWs === ws) continue;
            if(otherPlayer.team === newTeam && otherPlayer.previewLoad){
              ws.send(JSON.stringify({
                type: 'TEAM_LOADOUT_UPDATE',
                roomID,
                fromPID:  otherPlayer.playerID,
                fromName: otherPlayer.name,
                payload: { team: otherPlayer.team, loadout: otherPlayer.previewLoad, pts: otherPlayer.pts || 0 },
              }));
            }
          }
        }

        logReplayEvent(currentRoom, 'TEAM_LOADOUT_UPDATE', packet.payload, currentPlayer.playerID);
        break;
      }

      case 'PLAYER_READY': {
        const requestedReadyTeam = packet.payload?.team;
        const readyTeam = sanitizeTeam(requestedReadyTeam);
        if(requestedReadyTeam != null && !readyTeam){
          console.warn(`[Security] 玩家${currentPlayer.playerID} 送出不合法的 team 值（${JSON.stringify(requestedReadyTeam)}），已忽略此 PLAYER_READY 封包`);
          break;
        }
        // 記錄玩家準備狀態與編制
        currentRoom.readyPlayers = currentRoom.readyPlayers || {};
        currentRoom.readyPlayers[currentPlayer.playerID] = packet.payload;
        currentPlayer.team    = readyTeam;
        currentPlayer.loadout = packet.payload?.loadout;
        console.log(`[Ready] 玩家${currentPlayer.playerID} 準備就緒，房間共 ${Object.keys(currentRoom.readyPlayers).length} 人準備`);
        logReplayEvent(currentRoom, 'PLAYER_READY', packet.payload, currentPlayer.playerID);
        // 廣播給所有人（含自己），讓所有人更新等待室狀態
        // 分母排除觀察者——他們不會送 PLAYER_READY，混進分母會讓「已準備」永遠湊不滿
        broadcastAll(currentRoom, {
          type: 'READY_UPDATE',
          roomID,
          payload: {
            playerID:    currentPlayer.playerID,
            name:        currentPlayer.name,
            team:        currentPlayer.team,
            readyCount:  Object.keys(currentRoom.readyPlayers).length,
            totalCount:  Array.from(currentRoom.players.values()).filter(p => p.role !== 'SPECTATOR').length,
          }
        });
        break;
      }

      // ── 玩家取消準備：遊戲開始前才允許 ──
      case 'PLAYER_UNREADY':
        if(currentRoom.gameStarted) break;   // 遊戲開始後不能取消
        if(currentRoom.readyPlayers) delete currentRoom.readyPlayers[currentPlayer.playerID];
        console.log(`[Ready] 玩家${currentPlayer.playerID} 取消準備，房間共 ${Object.keys(currentRoom.readyPlayers || {}).length} 人準備`);
        logReplayEvent(currentRoom, 'PLAYER_UNREADY', {}, currentPlayer.playerID);
        broadcastAll(currentRoom, {
          type: 'READY_UPDATE',
          roomID,
          payload: {
            playerID:   currentPlayer.playerID,
            name:       currentPlayer.name,
            team:       currentPlayer.team,
            ready:      false,
            readyCount: Object.keys(currentRoom.readyPlayers || {}).length,
            totalCount: Array.from(currentRoom.players.values()).filter(p => p.role !== 'SPECTATOR').length,
          }
        });
        break;

      // ── 玩家完成出裝部署（殲滅類勝利條件用）：比照 PLAYER_READY 模式記錄+廣播計數，
      //    讓房主端知道「全員部署完畢」的時機，才能算殲滅比例的分母快照 ──
      case 'PLAYER_DEPLOYED': {
        currentRoom.deployedPlayers = currentRoom.deployedPlayers || {};
        currentRoom.deployedPlayers[currentPlayer.playerID] = true;
        console.log(`[Deploy] 玩家${currentPlayer.playerID} 部署完成，房間共 ${Object.keys(currentRoom.deployedPlayers).length} 人完成`);
        logReplayEvent(currentRoom, 'PLAYER_DEPLOYED', packet.payload, currentPlayer.playerID);
        broadcastAll(currentRoom, {
          type: 'DEPLOY_UPDATE',
          roomID,
          payload: {
            playerID:      currentPlayer.playerID,
            deployedCount: Object.keys(currentRoom.deployedPlayers).length,
            totalCount:    Array.from(currentRoom.players.values()).filter(p => p.role !== 'SPECTATOR').length,
          }
        });
        // ── 全員到齊：正式解鎖、開始計時（見 _releaseAllDeployedBarrier）──
        {
          const deployedCount = Object.keys(currentRoom.deployedPlayers).length;
          const totalCount = Array.from(currentRoom.players.values()).filter(p => p.role !== 'SPECTATOR').length;
          if(totalCount > 0 && deployedCount >= totalCount && !currentRoom.turnTimerHandle){
            _releaseAllDeployedBarrier(currentRoom, roomID, false);
          }
        }
        break;
      }

      // ── 殲滅比例分母快照（僅房主 PID=1 計算並送出）：純數字轉發，不做額外邏輯判斷 ──
      case 'STARTING_VALUE_SYNC':
        if(currentPlayer.playerID !== currentRoom.hostPID) break;   // 只收房主送的快照
        currentRoom.startingCombatValue = packet.payload;           // 保存，供晚加入／接手的房主使用
        logReplayEvent(currentRoom, 'STARTING_VALUE_SYNC', packet.payload, currentPlayer.playerID);
        broadcastAll(currentRoom, packet);
        break;

      // ── 控制點座標登錄：地圖產生後由任一玩家端送出（座標由地圖決定、各端算出來都一樣），
      //    伺服器只收第一份，之後忽略；收到後整房廣播 CP_STATE 讓所有人畫面一致 ──
      case 'CP_SET': {
        if(!currentRoom.gameStarted || currentRoom.cp) break;
        const pts = packet.payload?.points;
        if(!Array.isArray(pts) || pts.length < 1 || pts.length > 5) break;
        const clean = [];
        for(const p of pts){
          if(p && Number.isInteger(p.q) && Number.isInteger(p.r) && Math.abs(p.q) < 500 && Math.abs(p.r) < 500) clean.push({ q:p.q, r:p.r });
        }
        if(!clean.length) break;
        currentRoom.cp = { points: clean, scores: { RED:0, BLUE:0 }, owners: clean.map(() => null) };
        console.log(`[CP] 房間 ${roomID} 控制點登錄：${JSON.stringify(clean)}`);
        broadcastAll(currentRoom, { type:'CP_STATE', roomID, payload: _cpPublicState(currentRoom) });
        break;
      }

      // ── 宣布勝利：純轉發，不做回合鎖檢查（任何一方、任何時機都可能是第一手判定者，
      //    例如殲滅比例是在對方回合被打死才達標，也可能是回合結算逃兵致死時觸發）──
      case 'GAME_OVER':
        // 房主「提早結束」只允許房主（PID=1）送出，避免其他玩家偽造封包強制結束整場對局
        if(packet.payload?.reason === 'EARLY_END' && currentPlayer.playerID !== currentRoom.hostPID){
          console.warn(`[Security] 玩家${currentPlayer.playerID} 嘗試送出 EARLY_END（非房主），已忽略`);
          ws.send(JSON.stringify({ type:'ERROR', payload:{ msg:'只有房主可以提早結束對局' } }));
          break;
        }
        console.log(`[GameOver] 房間 ${roomID} 結束，獲勝方：${packet.payload?.winningTeam}（${packet.payload?.reason}）`);
        logReplayEvent(currentRoom, 'GAME_OVER', packet.payload, currentPlayer.playerID);
        broadcastAll(currentRoom, packet);
        break;

      // ── 賽後個人戰報：伺服器強制覆寫身分欄位（pid/name/team 以連線資料為準），整房轉發給其他人 ──
      case 'PERSONAL_STATS': {
        if(currentPlayer.role === 'SPECTATOR') break;
        const pp = packet.payload;
        if(!pp || typeof pp !== 'object') break;
        let raw; try{ raw = JSON.stringify(pp); }catch(e){ break; }
        if(raw.length > 4000) break;
        const num = v => (Number.isFinite(v) ? Math.max(0, Math.min(1e6, v)) : 0);
        const minV = v => (v === null || v === undefined) ? null : (Number.isFinite(v) ? Math.max(0, Math.min(100, v)) : null);
        const zr = Array.isArray(pp.zoneRolls) ? pp.zoneRolls : [0,0,0];
        const clean = {
          pid: currentPlayer.playerID, name: String(currentPlayer.name || '').slice(0, 32), team: currentPlayer.team,
          roleType: typeof pp.roleType === 'string' ? pp.roleType.slice(0, 32) : null,
          dmgDealt: num(pp.dmgDealt), dmgTaken: num(pp.dmgTaken), deaths: num(pp.deaths),
          artShots: num(pp.artShots), artHits: num(pp.artHits), mslShots: num(pp.mslShots), mslHits: num(pp.mslHits),
          resupply: num(pp.resupply), fortBuilt: num(pp.fortBuilt),
          zoneCasts: num(pp.zoneCasts), zoneRolls: [num(zr[0]), num(zr[1]), num(zr[2])],
          zoneHitFriend: num(pp.zoneHitFriend), zoneHitEnemy: num(pp.zoneHitEnemy),
          min: { food: minV(pp.min?.food), ammo: minV(pp.min?.ammo), fuel: minV(pp.min?.fuel) },
          lifeSum: num(pp.lifeSum), lifeCount: num(pp.lifeCount),
        };
        broadcast(currentRoom, { type:'PERSONAL_STATS', roomID, payload: clean }, ws);
        break;
      }

      // ── 賽後戰報攤牌：只轉發給其他人，不轉給自己 ──
      case 'MATCH_STATS_REVEAL':
        logReplayEvent(currentRoom, 'MATCH_STATS_REVEAL', packet.payload, currentPlayer.playerID);
        broadcast(currentRoom, packet, ws);
        break;

      case 'GAME_START':
        // 只有房主可以發送
        if(currentPlayer.playerID !== currentRoom.hostPID){
          ws.send(JSON.stringify({ type:'ERROR', payload:{ msg:'只有房主可以開始遊戲' } }));
          break;
        }

        // 開局時：非觀察者、非房主、沒按「準備就緒」的玩家 → 直接踢出伺服器（不變觀察者）
        const unreadyToKick = [];
        for(const [kw, kp] of currentRoom.players){
          if(kp.role === 'SPECTATOR' || kp.playerID === currentRoom.hostPID) continue;
          if(!(currentRoom.readyPlayers && currentRoom.readyPlayers[kp.playerID])) unreadyToKick.push([kw, kp]);
        }

        // 陣營選角現在是「同隊才看得到」，房主端已經看不到對方陣營的總點數，
        // 所以點數上限改由伺服器根據每個玩家自報的 pts 加總來把關（信任各端回報值，
        // 但至少確保房主不會因為看不到對方資料而漏檢查）
        {
          const teamPtsCheck = { RED: 0, BLUE: 0 };
          for(const p of currentRoom.players.values()){
            if(unreadyToKick.some(([, kp]) => kp === p)) continue;   // 即將被踢的人不計入點數
            if(p.team && teamPtsCheck[p.team] !== undefined){
              teamPtsCheck[p.team] += (p.pts || 0);
            }
          }
          const startMap = packet.payload?.mapType || currentRoom.lobbyMapType;
          currentRoom.lobbyMapType = startMap;
          const ptsLimit = isBigMap(startMap) ? 40 : 20;
          const joining = Array.from(currentRoom.players.values()).filter(p => p.role !== 'SPECTATOR').length - unreadyToKick.length;
          if(joining > roomCap(currentRoom)){
            ws.send(JSON.stringify({ type:'ERROR', payload:{ msg:`玩家 ${joining} 人，超過此地圖上限 ${roomCap(currentRoom)} 人` } }));
            break;
          }
          if(teamPtsCheck.RED > ptsLimit || teamPtsCheck.BLUE > ptsLimit){
            const overTeam = teamPtsCheck.RED > ptsLimit ? '紅軍' : '藍軍';
            const overPts  = teamPtsCheck.RED > ptsLimit ? teamPtsCheck.RED : teamPtsCheck.BLUE;
            ws.send(JSON.stringify({
              type: 'ERROR',
              payload: { msg: `${overTeam}點數超出上限（已用 ${overPts} / ${ptsLimit} 點），請該隊玩家調整編制後再開始` }
            }));
            break;
          }
        }

        // 通過點數檢查後，才真正踢掉未準備的玩家
        for(const [kw, kp] of unreadyToKick){
          kickPlayer(currentRoom, roomID, kw, kp, 'NOT_READY');
        }

        // 儲存房主送來的地圖種子
        if(packet.payload?.seed){
          currentRoom.mapConfig = { seed: packet.payload.seed, mapType: packet.payload.mapType };
        }
        currentRoom.gameStarted = true;
        currentRoom.cp = null; currentRoom.cpGameOverSent = false; // 控制點：新的一局從空白開始
        currentRoom.refugeeEvents = []; // 災民事件紀錄：新的一局從空白開始
        currentRoom.mobs = null;        // 暴民紀錄：新的一局從空白開始
        currentRoom.chiefLog = { turn:0, guides:0, supply:0, lastGuide:{}, seq:0, chiefCrates:new Set() }; // 地方首長行動次數：新的一局從空白開始
        // ── 強制開始處理：沒選陣營或沒選兵種的人轉為觀察者；
        //    有選好但沒按準備的人，把預覽編制當成正式編制 ──
        const forcedSpectators = [];
        for(const p of currentRoom.players.values()){
          if(p.role === 'SPECTATOR') continue;
          const preview = p.loadout || p.previewLoad;
          const hasLoadout = preview && Object.values(preview).some(n => n > 0);
          if(!p.team || !hasLoadout){
            p.role = 'SPECTATOR';
            forcedSpectators.push(p.playerID);
          } else if(!p.loadout){
            p.loadout = p.previewLoad;
          }
        }

        // ── IGO-UGO：紅軍永遠先手，但回合限時計時器「不」在這裡啟動。
        //    ⚠ 修正：這裡原本就呼叫了 startTurnTimer()，等於部署階段（大家選兵、
        //    擺單位）也在燒 120 秒倒數，導致部署完畢時紅軍可能只剩 80 秒。
        //    計時器改到全員 PLAYER_DEPLOYED 到齊時才啟動（見下方 ALL_DEPLOYED 邏輯），
        //    這裡只先確定陣營/回合數，deadline 留空，前端本來就是照這個設計寫的
        //    （_waitingForAllDeployed 會擋住行動、等 ALL_DEPLOYED 才解鎖）。
        currentRoom.activeTeam     = 'RED';
        currentRoom.turnCount      = 1;
        currentRoom.endedPlayers   = new Set();
        currentRoom.deployedPlayers = {};
        currentRoom.spawnedPlayers  = {};
        clearTurnTimer(currentRoom);
        currentRoom.turnDeadline = null;

        // 部署安全網：萬一有玩家卡住/斷線沒送出 PLAYER_DEPLOYED，90 秒後強制解鎖，
        // 避免全房卡死在等待畫面。
        if(currentRoom.deployBarrierHandle) clearTimeout(currentRoom.deployBarrierHandle);
        currentRoom.deployBarrierHandle = setTimeout(() => {
          if(currentRoom.gameStarted && !currentRoom.turnTimerHandle){
            console.log(`[Deploy] 房間 ${roomID}：90 秒部署安全網逾時，強制解鎖開戰`);
            _releaseAllDeployedBarrier(currentRoom, roomID, true);
          }
        }, 90 * 1000);

        console.log(`[Start] 房主啟動遊戲，房間 ${roomID}，種子=${currentRoom.mapConfig?.seed}，紅軍先手`);
        {
          const gameStartPayload = {
            spectatorPIDs: forcedSpectators,
            seed:    currentRoom.mapConfig?.seed,
            mapType: currentRoom.mapConfig?.mapType,
            players: Array.from(currentRoom.players.values())
              .filter(p => p.role !== 'SPECTATOR')
              .map(p=>({
                playerID: p.playerID,
                team:     p.team,
                loadout:  p.loadout,
              })),
            activeTeam:   currentRoom.activeTeam,
            turnCount:    currentRoom.turnCount,
            deadline:     currentRoom.turnDeadline,
            limitSeconds: TURN_TIME_LIMIT_SECONDS,
          };
          logReplayEvent(currentRoom, 'GAME_START', gameStartPayload, currentPlayer.playerID);
          broadcastAll(currentRoom, { type: 'GAME_START', roomID, payload: gameStartPayload });
        }
        break;

      case 'UNIT_SPAWN':
        // 記錄單位到房間快取（key = uid），並做出生點碰撞檢查
        if(!currentRoom.units) currentRoom.units = {};
        if(packet.payload?.uid){
          const uid = packet.payload.uid;

          // 安全檢查：uid 會被直接當成 currentRoom.units 的物件 key，
          // 不能是 '__proto__' 等危險字串（見 isSafeUnitID 說明），
          // 也統一要求是非空字串，避免 [object Object] 這類意外轉型。
          if(!isSafeUnitID(uid)){
            console.warn(`[Security] 玩家${currentPlayer.playerID} 送出不合法的 uid（${JSON.stringify(uid)}），已忽略此 UNIT_SPAWN 封包`);
            break;
          }

          let relocated = false;

          if(typeof packet.payload.q === 'number' && typeof packet.payload.r === 'number'){
            const resolved = resolveSpawnCollision(currentRoom, packet.payload.q, packet.payload.r, uid);
            if(resolved.relocated){
              console.log(`[Spawn] 單位 ${uid} 出生位置與隊友衝突，自動調整 (${packet.payload.q},${packet.payload.r}) → (${resolved.q},${resolved.r})`);
              packet.payload.q = resolved.q;
              packet.payload.r = resolved.r;
              relocated = true;
            }
          }

          currentRoom.units[uid] = {
            ...packet.payload,
            ownerPID: currentPlayer.playerID
          };

          // 斷線重連判斷「是否已部署」用：伺服器只要收過這名玩家的任何 UNIT_SPAWN，就視為他已經部署完成。
          // （PLAYER_DEPLOYED 要等部署後約 5 秒才會送出，這段空窗期斷線的人會被誤判成沒部署過，
          //  重連後又跑一次出生點選擇、造成單位重複。這個旗標只用在 JOIN_ACK.alreadyDeployed，
          //  不會影響 ALL_DEPLOYED 的全員到齊判斷。）
          if(!currentRoom.spawnedPlayers) currentRoom.spawnedPlayers = {};
          currentRoom.spawnedPlayers[currentPlayer.playerID] = true;

          // 若座標被調整過，連建立者本人也要收到校正後的封包，
          // 讓用戶端把自己的單位位置同步到伺服器認可的最終座標
          if(relocated){
            logReplayEvent(currentRoom, 'UNIT_SPAWN', packet.payload, currentPlayer.playerID);
            broadcastAll(currentRoom, packet);
            break;
          }
        }
        logReplayEvent(currentRoom, 'UNIT_SPAWN', packet.payload, currentPlayer.playerID);
        broadcast(currentRoom, packet, ws);
        break;

      case 'UNIT_MOVE':
        // ── IGO-UGO：不是你的陣營在動，直接丟棄，避免跟正在行動的陣營打架 ──
        if(!isActiveTeamPlayer(currentRoom, currentPlayer)){
          console.warn(`[Turn] 玩家${currentPlayer.playerID}（${currentPlayer.team}）非行動陣營（${currentRoom.activeTeam}），忽略 UNIT_MOVE`);
          break;
        }
        // 更新房間單位位置快取
        // 同 UNIT_SPAWN：uid 是直接拿來當 room.units 的物件 key，
        // 必須先過 isSafeUnitID() 這關，否則 '__proto__' 之類的值
        // 會污染整個 Object.prototype（見 isSafeUnitID 說明）。
        if(currentRoom.units && isSafeUnitID(packet.payload?.uid)){
          const u = currentRoom.units[packet.payload.uid];
          if(u){ u.q = packet.payload.q; u.r = packet.payload.r; }
        }
        logReplayEvent(currentRoom, 'UNIT_MOVE', packet.payload, currentPlayer.playerID);
        broadcast(currentRoom, packet, ws);
        break;

      case 'REQUEST_UNITS': {
        // 玩家要求取得目前房間內的單位快取。
        // ⚠ 效能修正：這裡以前是逐筆 ws.send()，繞過了批次佇列。
        //    當 N 個玩家「幾乎同時」在部署階段各自呼叫兩次 REQUEST_UNITS，
        //    會在同一瞬間對每個連線各自跑一個 O(房間單位數) 的同步 send 迴圈，
        //    總開銷是 O(N² × 每人單位數)——40 人、每人 15 單位時單一波峰就
        //    接近 4 萬筆 send()，會鎖住 event loop、瞬間吃爆記憶體，
        //    這正是造成「幾乎還沒回合動作就斷線／OOM」的主因。
        //    改成走 _enqueue()：同一連線在同一個 100ms tick 內要收到的所有
        //    單位，會被 flush 迴圈自動合併成一則 BATCH 訊息一次送出，
        //    client 端本來就有解 BATCH 的邏輯，不用改前端。
        //
        // ── 斷線重連（includeOwn=true）──────────────────────────────
        // 平常只推「別人的」單位（自己的單位本來就在自己畫面上）。但重連/重載頁面後，
        // 自己的單位也不在本地了，如果伺服器繼續濾掉，玩家就沒有任何己方單位 →
        // 視野矩陣是空的 → 整張地圖被迷霧蓋成全黑。所以重連時前端會帶
        // includeOwn:true，這裡連自己的單位一起推，並在最後補一則 UNITS_SYNC_DONE
        // （附上這次推送的完整 uid 清單），讓前端知道「補課完成」，
        // 也能據此清掉斷線期間已經陣亡、本地卻還殘留的幽靈單位。
        const includeOwn = !!packet.payload?.includeOwn;
        const myPID = currentPlayer.playerID;
        let pushCount = 0;
        const sentUIDs = [];
        if(currentRoom.units){
          for(const uid of Object.keys(currentRoom.units)){
            const u = currentRoom.units[uid];
            if(includeOwn || u.ownerPID !== myPID){
              _enqueue(ws, { type: 'UNIT_SPAWN', roomID, payload: u });
              pushCount++;
              if(includeOwn) sentUIDs.push(uid);
            }
          }
        }
        if(includeOwn){
          _enqueue(ws, { type: 'UNITS_SYNC_DONE', roomID, payload: { uids: sentUIDs } });
        }
        console.log(`[Units] 推送 ${pushCount} 個單位給玩家${myPID}（批次佇列${includeOwn ? '，含自己單位/重連補課' : ''}）`);
        break;
      }

      case 'EXPORT_REPLAY':
        // 玩家主動請求下載本局回放紀錄（僅回給發送者本人，不廣播）
        // 事件本來就是 JSON 字串，直接拼接，不必先 parse 再 stringify（格式與舊版完全相同）
        ws.send(JSON.stringify({
          type: 'REPLAY_DATA',
          roomID,
          payload: {
            roomID,
            turnCount: currentRoom.turnCount || 1,
            exportedAt: Date.now(),
            events: '__EVENTS__',
          }
        }).replace('"__EVENTS__"', () => '[' + (currentRoom.replayEvents || []).join(',') + ']'));
        console.log(`[Replay] 玩家${currentPlayer.playerID} 下載房間 ${roomID} 回放紀錄（共 ${(currentRoom.replayEvents||[]).length} 筆事件）`);
        break;

      case 'ATTACK_RESULT':
        if(!isActiveTeamPlayer(currentRoom, currentPlayer)){
          console.warn(`[Turn] 玩家${currentPlayer.playerID}（${currentPlayer.team}）非行動陣營（${currentRoom.activeTeam}），忽略 ATTACK_RESULT`);
          break;
        }
        // 同步／清除房間單位快取，避免陣亡單位被 REQUEST_UNITS 補課復活
        _syncUnitHPInRoom(currentRoom, packet.payload?.attackerUID, packet.payload?.attackerHP);
        _syncUnitHPInRoom(currentRoom, packet.payload?.defenderUID, packet.payload?.defenderHP);
        logReplayEvent(currentRoom, 'ATTACK_RESULT', packet.payload, currentPlayer.playerID);
        broadcast(currentRoom, packet, ws);
        break;

      // ── BVR 座標射擊／TOW 飛彈：遠程攻擊結果（傷害＋城鎮民心同步）──
      case 'RANGED_ATTACK_RESULT':
        if(!isActiveTeamPlayer(currentRoom, currentPlayer)){
          console.warn(`[Turn] 玩家${currentPlayer.playerID}（${currentPlayer.team}）非行動陣營（${currentRoom.activeTeam}），忽略 RANGED_ATTACK_RESULT`);
          break;
        }
        _syncUnitHPInRoom(currentRoom, packet.payload?.defenderUID, packet.payload?.defenderHP);
        logReplayEvent(currentRoom, 'RANGED_ATTACK_RESULT', packet.payload, currentPlayer.playerID);
        broadcast(currentRoom, packet, ws);
        break;

      // ── 砲宣彈：城鎮民心同步 ──
      case 'PSY_SHELL_RESULT':
        if(!isActiveTeamPlayer(currentRoom, currentPlayer)){
          console.warn(`[Turn] 玩家${currentPlayer.playerID}（${currentPlayer.team}）非行動陣營（${currentRoom.activeTeam}），忽略 PSY_SHELL_RESULT`);
          break;
        }
        logReplayEvent(currentRoom, 'PSY_SHELL_RESULT', packet.payload, currentPlayer.playerID);
        broadcast(currentRoom, packet, ws);
        break;

      // ── PSYOPS 廣播：城鎮民心同步（bug 修正：原本這個動作完全沒有對應的網路封包）──
      case 'PSYOPS_BROADCAST_RESULT':
        if(!isActiveTeamPlayer(currentRoom, currentPlayer)){
          console.warn(`[Turn] 玩家${currentPlayer.playerID}（${currentPlayer.team}）非行動陣營（${currentRoom.activeTeam}），忽略 PSYOPS_BROADCAST_RESULT`);
          break;
        }
        logReplayEvent(currentRoom, 'PSYOPS_BROADCAST_RESULT', packet.payload, currentPlayer.playerID);
        broadcast(currentRoom, packet, ws);
        break;

      // ── 後勤操作結果：裝載/傳輸/補給/配屬補給/領取/掠奪/充填/部署，
      //    同步單位自己的 hp/food/ammo/fuel/supply/cargo* 欄位（可能影響隊友控制的單位）。
      //    只送給「同隊」——彈藥/油料/糧食是設計上要對敵方保密的機密數值，
      //    不能像 hp/位置那樣整房廣播 ──
      case 'UNIT_SUPPLY_SYNC':
        if(!isActiveTeamPlayer(currentRoom, currentPlayer)){
          console.warn(`[Turn] 玩家${currentPlayer.playerID}（${currentPlayer.team}）非行動陣營（${currentRoom.activeTeam}），忽略 UNIT_SUPPLY_SYNC`);
          break;
        }
        logReplayEvent(currentRoom, 'UNIT_SUPPLY_SYNC', packet.payload, currentPlayer.playerID);
        broadcastToTeam(currentRoom, packet, currentPlayer.team, ws);
        break;

      // ── 地雷佈設：對方步兵佈雷，廣播給房間內其他人 ──
      case 'MINE_PLACE':
        if(!isActiveTeamPlayer(currentRoom, currentPlayer)){
          console.warn(`[Turn] 玩家${currentPlayer.playerID}（${currentPlayer.team}）非行動陣營（${currentRoom.activeTeam}），忽略 MINE_PLACE`);
          break;
        }
        logReplayEvent(currentRoom, 'MINE_PLACE', packet.payload, currentPlayer.playerID);
        broadcast(currentRoom, packet, ws);
        break;

      // ── 地雷拆除：對方步兵拆雷，廣播給房間內其他人 ──
      case 'MINE_DEFUSE':
        if(!isActiveTeamPlayer(currentRoom, currentPlayer)){
          console.warn(`[Turn] 玩家${currentPlayer.playerID}（${currentPlayer.team}）非行動陣營（${currentRoom.activeTeam}），忽略 MINE_DEFUSE`);
          break;
        }
        logReplayEvent(currentRoom, 'MINE_DEFUSE', packet.payload, currentPlayer.playerID);
        broadcast(currentRoom, packet, ws);
        break;

      // ── 城鎮事件結果：進城觸發的隨機事件是在觸發者自己的電腦上算的，
      //    這裡只是單純把最終狀態轉發出去。事件本身+座標屬於我方私有資訊，
      //    bug 修正：原本誤用 broadcast() 送給整房（含敵隊），跟前端註解講的
      //    「敵方收不到」不一致，改成 broadcastToTeam 才是原本設計的行為 ──
      case 'TOWN_EVENT_SYNC':
        if(!isActiveTeamPlayer(currentRoom, currentPlayer)){
          console.warn(`[Turn] 玩家${currentPlayer.playerID}（${currentPlayer.team}）非行動陣營（${currentRoom.activeTeam}），忽略 TOWN_EVENT_SYNC`);
          break;
        }
        logReplayEvent(currentRoom, 'TOWN_EVENT_SYNC', packet.payload, currentPlayer.playerID);
        broadcastToTeam(currentRoom, packet, currentPlayer.team, ws);
        break;

      // ── 回合結算耗損：斷糧/士氣/逃兵扣血，每回合開始時對「自己」的所有
      //    單位跑一次。裡面含 food/fuel/morale 這種機密後勤數值，跟
      //    UNIT_SUPPLY_SYNC 一樣只送給同隊——不做回合鎖檢查，因為這是
      //    「輪到自己陣營開始時」的被動結算，不是主動操作 ──
      case 'TURN_UPKEEP_SYNC':
        logReplayEvent(currentRoom, 'TURN_UPKEEP_SYNC', packet.payload, currentPlayer.playerID);
        broadcastToTeam(currentRoom, packet, currentPlayer.team, ws);
        break;

      // ── 殲滅值同步（勝利條件用）：只含 {RED, BLUE} 兩個數字，不含任何單位細節，
      //    整房廣播讓雙方殲滅比例畫面一致。來源可能是戰鬥擊殺（行動陣營才會觸發，
      //    天然受回合鎖保護）也可能是回合結算逃兵致死（比照 TURN_UPKEEP_SYNC 不做
      //    回合鎖檢查），所以這裡刻意不加 isActiveTeamPlayer 檢查 ──
      case 'KILL_TALLY_SYNC':
        logReplayEvent(currentRoom, 'KILL_TALLY_SYNC', packet.payload, currentPlayer.playerID);
        broadcast(currentRoom, packet, ws);
        break;

      // ── 死亡事件保底同步：只帶 uid 的極簡封包，任何死因（近戰/遠程/地雷/
      //    斷糧潰散…）都會送一份，是所有死亡路徑共用的最後一道保險。
      //    不限定必須是行動陣營才能送——反擊致死、逃兵潰散等都可能在非
      //    行動陣營玩家的本地端判定出來，這裡刻意不加 isActiveTeamPlayer 限制。──
      case 'UNIT_DEATH_SYNC':
        if(currentRoom.commStations && isSafeUnitID(packet.payload?.uid)) delete currentRoom.commStations[packet.payload.uid];   // 通信站陣亡
        _syncUnitHPInRoom(currentRoom, packet.payload?.uid, 0);
        logReplayEvent(currentRoom, 'UNIT_DEATH_SYNC', packet.payload, currentPlayer.playerID);
        broadcast(currentRoom, packet, ws);
        break;

      // ── 單位 HP 同步：目前用於車輛維修。HP 是公開戰場資訊（敵方本來就
      //    看得到血量，攻擊判定要用），不像 food/fuel 需要保密，所以跟
      //    ATTACK_RESULT 一樣整房廣播 ──
      case 'UNIT_HP_SYNC':
        if(!isActiveTeamPlayer(currentRoom, currentPlayer)){
          console.warn(`[Turn] 玩家${currentPlayer.playerID}（${currentPlayer.team}）非行動陣營（${currentRoom.activeTeam}），忽略 UNIT_HP_SYNC`);
          break;
        }
        _syncUnitHPInRoom(currentRoom, packet.payload?.unitUID, packet.payload?.hp);
        logReplayEvent(currentRoom, 'UNIT_HP_SYNC', packet.payload, currentPlayer.playerID);
        broadcast(currentRoom, packet, ws);
        break;

      // ── 政戰區域施放：雙方都需要看到（效果會影響敵我單位），整房廣播。
      //    伺服器保存清單，供斷線重連／晚加入者還原；欄位全部重新整理過再存／轉發 ──
      case 'ZONE_CAST': {
        if(!isActiveTeamPlayer(currentRoom, currentPlayer)){
          console.warn(`[Turn] 玩家${currentPlayer.playerID}（${currentPlayer.team}）非行動陣營，忽略 ZONE_CAST`);
          break;
        }
        const zp = packet.payload || {};
        const zSkill = Number(zp.skill), zQ = Number(zp.q), zR = Number(zp.r);
        const zDur = Number(zp.duration), zRad = Number(zp.radius), zTurn = Number(zp.castTurn);
        if(![zSkill,zQ,zR,zDur,zRad,zTurn].every(Number.isInteger)
           || zSkill < 1 || zSkill > 10 || zDur < 0 || zDur > 4 || zRad < 1 || zRad > 6 || zTurn < 1){
          console.warn(`[Security] 玩家${currentPlayer.playerID} 送出不合法的 ZONE_CAST，已忽略`);
          break;
        }
        const zone = {
          id: String(zp.id || '').slice(0, 64),
          uid: zp.uid, pid: currentPlayer.playerID, team: currentPlayer.team,
          skill: zSkill, q: zQ, r: zR, radius: zRad, castTurn: zTurn, duration: zDur,
          roll: Number.isInteger(zp.roll) ? zp.roll : null,
        };
        if(!zone.id) break;
        if(!currentRoom.zones) currentRoom.zones = [];
        if(currentRoom.zones.some(z => z.id === zone.id)) break;
        if(currentRoom.zones.length >= 400) currentRoom.zones.shift();
        currentRoom.zones.push(zone);
        logReplayEvent(currentRoom, 'ZONE_CAST', zone, currentPlayer.playerID);
        broadcast(currentRoom, { type:'ZONE_CAST', roomID, payload: zone }, ws);
        break;
      }

      // ── 構築工事等級：整房廣播（敵方畫面只在視野內才畫），伺服器保存供重連還原 ──
      case 'FORT_SYNC': {
        if(!isActiveTeamPlayer(currentRoom, currentPlayer)) break;
        const fp = packet.payload || {};
        const fq = Number(fp.q), fr = Number(fp.r), fl = Number(fp.level);
        if(![fq,fr,fl].every(Number.isInteger) || Math.abs(fq) > 200 || Math.abs(fr) > 200 || fl < 0 || fl > 3){
          console.warn(`[Security] 玩家${currentPlayer.playerID} 送出不合法的 FORT_SYNC，已忽略`);
          break;
        }
        if(!currentRoom.forts) currentRoom.forts = {};
        const fk = `${fq},${fr}`;
        if(fl > 0){
          if(!currentRoom.forts[fk] && Object.keys(currentRoom.forts).length >= 2000) break;
          currentRoom.forts[fk] = fl;
        } else delete currentRoom.forts[fk];
        const fpay = { q: fq, r: fr, level: fl };
        logReplayEvent(currentRoom, 'FORT_SYNC', fpay, currentPlayer.playerID);
        broadcast(currentRoom, { type:'FORT_SYNC', roomID, payload: fpay }, ws);
        break;
      }

      // ── 通信站架設／撤收：伺服器保存（供重連還原、電子偵查查詢），只轉發給同隊 ──
      case 'COMM_STATION': {
        if(!isActiveTeamPlayer(currentRoom, currentPlayer)) break;
        const cp = packet.payload || {};
        if(!isSafeUnitID(cp.uid)) break;
        const cq = Number(cp.q), cr = Number(cp.r);
        if(!Number.isInteger(cq) || !Number.isInteger(cr)) break;
        if(!currentRoom.commStations) currentRoom.commStations = {};
        const station = { uid: cp.uid, team: currentPlayer.team, q: cq, r: cr, pid: currentPlayer.playerID };
        if(cp.deployed){
          if(Object.keys(currentRoom.commStations).length >= 200) break;
          currentRoom.commStations[cp.uid] = station;
        } else {
          delete currentRoom.commStations[cp.uid];
        }
        logReplayEvent(currentRoom, 'COMM_STATION', { ...station, deployed: !!cp.deployed }, currentPlayer.playerID);
        broadcastToTeam(currentRoom, { type:'COMM_STATION', roomID, payload:{ ...station, deployed: !!cp.deployed } }, currentPlayer.team, ws);
        break;
      }

      // ── 電子偵查：只查「敵方」已架設的通信站，結果只回給施放者（座標，不含 uid）──
      case 'ELECTRONIC_RECON': {
        if(!isActiveTeamPlayer(currentRoom, currentPlayer)) break;
        const ep = packet.payload || {};
        const eq = Number(ep.q), er = Number(ep.r);
        const eRad = Math.min(6, Math.max(0, Number(ep.radius)));
        if(!Number.isInteger(eq) || !Number.isInteger(er) || !Number.isFinite(eRad)) break;
        const hexDist = (q1, r1, q2, r2) => Math.max(Math.abs(q1 - q2), Math.abs(r1 - r2), Math.abs((-q1 - r1) - (-q2 - r2)));
        const found = Object.values(currentRoom.commStations || {})
          .filter(s => s.team !== currentPlayer.team && hexDist(eq, er, s.q, s.r) <= eRad)
          .map(s => ({ q: s.q, r: s.r }));
        logReplayEvent(currentRoom, 'ELECTRONIC_RECON', { q: eq, r: er, radius: eRad, found: found.length }, currentPlayer.playerID);
        ws.send(JSON.stringify({ type:'ELECTRONIC_RECON_RESULT', roomID, payload:{ q: eq, r: er, radius: eRad, stations: found } }));
        break;
      }

      case 'INTEL_SYNC':
        logReplayEvent(currentRoom, 'INTEL_SYNC', packet.payload, currentPlayer.playerID);
        // 修正：戰術標註是「我方私有情報」，之前誤用 broadcast() 送給全房間（含敵隊），
        // 敵方因此看得到你標的地雷/目擊位置。改成只送給同隊。
        broadcastToTeam(currentRoom, packet, currentPlayer.team, ws);
        break;

      case 'DEPOT_SYNC':
        if(!isActiveTeamPlayer(currentRoom, currentPlayer)){
          console.warn(`[Turn] 玩家${currentPlayer.playerID}（${currentPlayer.team}）非行動陣營（${currentRoom.activeTeam}），忽略 DEPOT_SYNC`);
          break;
        }
        // 快取進房間狀態，供晚加入/重連玩家用 REQUEST_DEPOTS 補課
        if(packet.payload?.q != null && packet.payload?.r != null){
          if(!currentRoom.depots) currentRoom.depots = {};
          currentRoom.depots[`${packet.payload.q},${packet.payload.r}`] = packet.payload;
        }
        logReplayEvent(currentRoom, 'DEPOT_SYNC', packet.payload, currentPlayer.playerID);
        broadcast(currentRoom, packet, ws);
        break;

      case 'DEPOT_REMOVE':
        if(!isActiveTeamPlayer(currentRoom, currentPlayer)){
          console.warn(`[Turn] 玩家${currentPlayer.playerID}（${currentPlayer.team}）非行動陣營（${currentRoom.activeTeam}），忽略 DEPOT_REMOVE`);
          break;
        }
        if(currentRoom.depots && packet.payload?.q != null && packet.payload?.r != null){
          delete currentRoom.depots[`${packet.payload.q},${packet.payload.r}`];
        }
        logReplayEvent(currentRoom, 'DEPOT_REMOVE', packet.payload, currentPlayer.playerID);
        broadcast(currentRoom, packet, ws);
        break;

      case 'REQUEST_DEPOTS':
        // 晚加入/重新連線的玩家要求取得目前所有補給點狀態（補課）
        // 同 REQUEST_UNITS：改走批次佇列，避免大量玩家同時補課時的 send() 風暴
        if(currentRoom.depots){
          for(const key of Object.keys(currentRoom.depots)){
            _enqueue(ws, { type: 'DEPOT_SYNC', roomID, payload: currentRoom.depots[key] });
          }
          console.log(`[Depot] 推送 ${Object.keys(currentRoom.depots).length} 個補給點給玩家${currentPlayer.playerID}（批次佇列）`);
        }
        break;

      // ── 補給箱（v102新增：空投物資落地未被立即領取時生成的可撿取箱）──
      case 'SUPPLY_CRATE_SYNC':
        if(!isActiveTeamPlayer(currentRoom, currentPlayer)){
          console.warn(`[Turn] 玩家${currentPlayer.playerID}（${currentPlayer.team}）非行動陣營（${currentRoom.activeTeam}），忽略 SUPPLY_CRATE_SYNC`);
          break;
        }
        if(packet.payload?.q != null && packet.payload?.r != null){
          if(!currentRoom.crates) currentRoom.crates = {};
          currentRoom.crates[`${packet.payload.q},${packet.payload.r}`] = packet.payload;
        }
        logReplayEvent(currentRoom, 'SUPPLY_CRATE_SYNC', packet.payload, currentPlayer.playerID);
        broadcast(currentRoom, packet, ws);
        break;

      case 'SUPPLY_CRATE_REMOVE':
        if(!isActiveTeamPlayer(currentRoom, currentPlayer)){
          console.warn(`[Turn] 玩家${currentPlayer.playerID}（${currentPlayer.team}）非行動陣營（${currentRoom.activeTeam}），忽略 SUPPLY_CRATE_REMOVE`);
          break;
        }
        if(currentRoom.crates && packet.payload?.q != null && packet.payload?.r != null){
          delete currentRoom.crates[`${packet.payload.q},${packet.payload.r}`];
        }
        logReplayEvent(currentRoom, 'SUPPLY_CRATE_REMOVE', packet.payload, currentPlayer.playerID);
        broadcast(currentRoom, packet, ws);
        break;

      // ── 大廳「重新整理」：把「目前還在房間裡、同陣營」的隊友選角重新送給請求者，
      //    最後送 LOADOUTS_SYNC_DONE 告知名單已送完（client 據此清掉已離開者的殘留預覽）。
      //    只回同隊資料（與 TEAM_LOADOUT_UPDATE 的隱私規則一致），只在遊戲開始前有意義。
      case 'REQUEST_LOADOUTS': {
        if(currentRoom.gameStarted || !currentPlayer.team) break;
        for(const [otherWs, otherPlayer] of currentRoom.players){
          if(otherWs === ws) continue;
          if(otherPlayer.team === currentPlayer.team && otherPlayer.previewLoad){
            ws.send(JSON.stringify({
              type: 'TEAM_LOADOUT_UPDATE',
              roomID,
              fromPID:  otherPlayer.playerID,
              fromName: otherPlayer.name,
              payload: { team: otherPlayer.team, loadout: otherPlayer.previewLoad, pts: otherPlayer.pts || 0 },
            }));
          }
        }
        ws.send(JSON.stringify({ type: 'LOADOUTS_SYNC_DONE', roomID, payload: {} }));
        break;
      }

      case 'REQUEST_CRATES':
        // 晚加入/重新連線的玩家要求取得目前所有補給箱狀態（補課）
        // 同上：改走批次佇列
        if(currentRoom.crates){
          for(const key of Object.keys(currentRoom.crates)){
            _enqueue(ws, { type: 'SUPPLY_CRATE_SYNC', roomID, payload: currentRoom.crates[key] });
          }
          console.log(`[Crate] 推送 ${Object.keys(currentRoom.crates).length} 個補給箱給玩家${currentPlayer.playerID}（批次佇列）`);
        }
        break;

      // ── 地方首長（獨立於紅藍的第三方角色）────────────────────────────
      //    首長 = 「通過管理員密碼的觀察者」：不佔紅藍名額、地圖全開（沿用觀察者視角）、
      //    不能指揮任何單位。全房只能有 1 位。
      case 'CHIEF_CLAIM': {
        if(currentPlayer.role !== 'SPECTATOR'){
          ws.send(JSON.stringify({ type:'ERROR', payload:{ msg:'請先切換成觀察者身份，才能擔任地方首長' } }));
          break;
        }
        if(!ADMIN_KEY){
          ws.send(JSON.stringify({ type:'ERROR', payload:{ msg:'伺服器尚未設定管理員密碼（ADMIN_KEY）' } }));
          break;
        }
        if(!isValidAdminKey(packet.payload?.key)){
          _adminFails++;
          console.warn(`[Security] 玩家${currentPlayer.playerID} 地方首長密碼錯誤（第 ${_adminFails} 次）`);
          ws.send(JSON.stringify({ type:'ERROR', payload:{ msg:'管理員密碼錯誤' } }));
          if(_adminFails >= 5) ws.close();
          break;
        }
        if(currentPlayer.isChief){
          ws.send(JSON.stringify({ type:'CHIEF_GRANTED', roomID, payload:{ playerID: currentPlayer.playerID } }));
          break;
        }
        let _other = null;
        for(const [, p] of currentRoom.players){ if(p !== currentPlayer && p.isChief){ _other = p; break; } }
        if(_other){
          ws.send(JSON.stringify({ type:'ERROR', payload:{ msg:`本房已有地方首長（${_other.name}）` } }));
          break;
        }
        currentPlayer.isChief = true;
        console.log(`[Chief] ${currentPlayer.name}（玩家${currentPlayer.playerID}）成為房間 ${roomID} 的地方首長`);
        logReplayEvent(currentRoom, 'CHIEF_CLAIM', { playerID: currentPlayer.playerID, name: currentPlayer.name }, currentPlayer.playerID);
        ws.send(JSON.stringify({ type:'CHIEF_GRANTED', roomID, payload:{ playerID: currentPlayer.playerID } }));
        broadcast(currentRoom, { type:'CHIEF_STATUS', roomID, payload:{ playerID: currentPlayer.playerID, name: currentPlayer.name } }, ws);
        break;
      }

      // 首長行動：GUIDE（引導災民）／CRATE_ADD（生成物資）／DESTROY（破壞物資）
      //   由伺服器檢查次數、標上「生效回合」，再轉成既有的 REFUGEE_EVENT／SUPPLY_CRATE_*／DEPOT_REMOVE
      //   廣播給全房，所以各端的處理流程跟玩家自己做的一樣；同時把「首長行動＋理由」寫進回放。
      case 'CHIEF_ACTION': {
        if(!currentPlayer.isChief){
          ws.send(JSON.stringify({ type:'ERROR', payload:{ msg:'只有地方首長可以執行此動作' } }));
          break;
        }
        const _errTo = (m) => ws.send(JSON.stringify({ type:'ERROR', payload:{ msg:m } }));
        if(!currentRoom.gameStarted || currentRoom.gameOver){ _errTo('遊戲進行中才能執行首長動作'); break; }
        const a = packet.payload;
        if(!a || typeof a !== 'object') break;
        const turn = currentRoom.turnCount || 1;
        if(!currentRoom.chiefLog) currentRoom.chiefLog = { turn:0, guides:0, supply:0, lastGuide:{}, seq:0, chiefCrates:new Set() };
        const L = currentRoom.chiefLog;
        if(L.turn !== turn){ L.turn = turn; L.guides = 0; L.supply = 0; }
        const CHIEF_GUIDE_PER_TURN = 2, CHIEF_GUIDE_COOLDOWN = 2, CHIEF_SUPPLY_PER_TURN = 3, CHIEF_CRATE_MAX = 12;
        const reason = (typeof a.reason === 'string') ? a.reason.replace(/[\r\n]+/g,' ').slice(0, 60) : '';
        const inRange = (v) => Number.isInteger(v) && v >= -300 && v <= 300;

        if(a.op === 'GUIDE'){
          if(!Number.isInteger(a.id) || a.id < 1 || a.id > 9999){ _errTo('災民編號不正確'); break; }
          const mode = a.mode;
          if(mode !== 'GO' && mode !== 'AWAY' && mode !== 'STAY'){ _errTo('引導方式不正確'); break; }
          if(mode !== 'STAY' && (!inRange(a.q) || !inRange(a.r))){ _errTo('目標格不正確'); break; }
          if(L.guides >= CHIEF_GUIDE_PER_TURN){ _errTo(`本回合引導次數已用完（每回合最多 ${CHIEF_GUIDE_PER_TURN} 組）`); break; }
          const last = L.lastGuide[a.id];
          if(last != null && turn - last < CHIEF_GUIDE_COOLDOWN){ _errTo(`同一組災民要隔 ${CHIEF_GUIDE_COOLDOWN} 回合才能再改引導`); break; }
          if(!currentRoom.refugeeEvents) currentRoom.refugeeEvents = [];
          if(currentRoom.refugeeEvents.length >= 500){ _errTo('災民事件已達上限'); break; }
          L.guides++; L.lastGuide[a.id] = turn; L.seq++;
          const ev = { op:'GUIDE', id:a.id, mode, turn, from: turn + 1, eid:`GUIDE:${a.id}:${turn}:${L.seq}` };
          if(mode !== 'STAY'){ ev.q = a.q; ev.r = a.r; }
          currentRoom.refugeeEvents.push(ev);
          logReplayEvent(currentRoom, 'REFUGEE_EVENT', ev, currentPlayer.playerID);
          logReplayEvent(currentRoom, 'CHIEF_ACTION', { op:'GUIDE', id:a.id, mode, q:ev.q, r:ev.r, turn, reason }, currentPlayer.playerID);
          broadcastAll(currentRoom, { type:'REFUGEE_EVENT', roomID, payload: ev });
          ws.send(JSON.stringify({ type:'CHIEF_RESULT', roomID, payload:{ op:'GUIDE', ok:true, left: CHIEF_GUIDE_PER_TURN - L.guides } }));
        }
        else if(a.op === 'CRATE_ADD'){
          if(!inRange(a.q) || !inRange(a.r)){ _errTo('目標格不正確'); break; }
          if(a.team !== 'RED' && a.team !== 'BLUE'){ _errTo('請指定援助的陣營'); break; }
          if(!['food','ammo','fuel'].includes(a.field)){ _errTo('物資種類不正確'); break; }
          const amt = Number(a.amount);
          if(!Number.isInteger(amt) || amt < 1 || amt > 20){ _errTo('物資數量須為 1～20'); break; }
          if(L.supply >= CHIEF_SUPPLY_PER_TURN){ _errTo(`本回合物資動作已用完（每回合最多 ${CHIEF_SUPPLY_PER_TURN} 次）`); break; }
          const key = `${a.q},${a.r}`;
          if(!currentRoom.crates) currentRoom.crates = {};
          if(!L.chiefCrates.has(key) && L.chiefCrates.size >= CHIEF_CRATE_MAX){ _errTo(`首長放置的物資箱已達上限（${CHIEF_CRATE_MAX} 個）`); break; }
          L.supply++; L.chiefCrates.add(key);
          const crate = { q:a.q, r:a.r, team:a.team, field:a.field, amount:amt };
          currentRoom.crates[key] = crate;
          logReplayEvent(currentRoom, 'SUPPLY_CRATE_SYNC', crate, currentPlayer.playerID);
          logReplayEvent(currentRoom, 'CHIEF_ACTION', { op:'CRATE_ADD', q:a.q, r:a.r, team:a.team, field:a.field, amount:amt, turn, reason }, currentPlayer.playerID);
          broadcastAll(currentRoom, { type:'SUPPLY_CRATE_SYNC', roomID, payload: crate });
          ws.send(JSON.stringify({ type:'CHIEF_RESULT', roomID, payload:{ op:'CRATE_ADD', ok:true, left: CHIEF_SUPPLY_PER_TURN - L.supply } }));
        }
        else if(a.op === 'DESTROY'){
          if(!inRange(a.q) || !inRange(a.r)){ _errTo('目標格不正確'); break; }
          if(L.supply >= CHIEF_SUPPLY_PER_TURN){ _errTo(`本回合物資動作已用完（每回合最多 ${CHIEF_SUPPLY_PER_TURN} 次）`); break; }
          const key = `${a.q},${a.r}`;
          const hasCrate = !!(currentRoom.crates && currentRoom.crates[key]);
          const hasDepot = !!(currentRoom.depots && currentRoom.depots[key]);
          if(!hasCrate && !hasDepot){ _errTo('該格沒有可破壞的物資'); break; }
          L.supply++;
          const pos = { q:a.q, r:a.r };
          if(hasCrate){
            delete currentRoom.crates[key]; L.chiefCrates.delete(key);
            logReplayEvent(currentRoom, 'SUPPLY_CRATE_REMOVE', pos, currentPlayer.playerID);
            broadcastAll(currentRoom, { type:'SUPPLY_CRATE_REMOVE', roomID, payload: pos });
          }
          if(hasDepot){
            delete currentRoom.depots[key];
            logReplayEvent(currentRoom, 'DEPOT_REMOVE', pos, currentPlayer.playerID);
            broadcastAll(currentRoom, { type:'DEPOT_REMOVE', roomID, payload: pos });
          }
          logReplayEvent(currentRoom, 'CHIEF_ACTION', { op:'DESTROY', q:a.q, r:a.r, crate:hasCrate, depot:hasDepot, turn, reason }, currentPlayer.playerID);
          ws.send(JSON.stringify({ type:'CHIEF_RESULT', roomID, payload:{ op:'DESTROY', ok:true, left: CHIEF_SUPPLY_PER_TURN - L.supply } }));
        }
        break;
      }

      // ── 災民事件（偷竊 STEAL / 擊殺 KILL / 給糧安置 AID / 心戰車勸導 CALM）──
      //    災民本身是各端依「地圖種子＋回合數」自行推算的，伺服器不模擬；
      //    這裡只負責：驗證格式、存下事件（重連補課用）、寫進回放、轉發給全房。
      case 'REFUGEE_EVENT': {
        if(!isActiveTeamPlayer(currentRoom, currentPlayer)){
          console.warn(`[Turn] 玩家${currentPlayer.playerID}（${currentPlayer.team}）非行動陣營（${currentRoom.activeTeam}），忽略 REFUGEE_EVENT`);
          break;
        }
        const rev = packet.payload;
        if(!rev || !Number.isInteger(rev.id) || !['STEAL','KILL','AID','CALM'].includes(rev.op)) break;
        if(typeof rev.eid !== 'string' || rev.eid.length > 80) break;
        if(!currentRoom.refugeeEvents) currentRoom.refugeeEvents = [];
        if(currentRoom.refugeeEvents.length >= 500) break;
        if(currentRoom.refugeeEvents.some(e => e.eid === rev.eid)) break; // 重複事件不再處理
        currentRoom.refugeeEvents.push(rev);
        logReplayEvent(currentRoom, 'REFUGEE_EVENT', rev, currentPlayer.playerID);
        broadcast(currentRoom, packet, ws);
        break;
      }

      // ── 暴民事件（第一批：SPAWN 生成／KILL 擊殺）──
      //    與災民不同，暴民由「單位靠近」觸發，各端因戰場迷霧看到的不同，所以由伺服器仲裁：
      //    全圖上限 4、每城市上限 2、同城市同回合只生成一次、被殺後 RESPAWN_DELAY 回合內不再生成。
      //    通過後由伺服器指派編號並廣播給「全房（含發送者）」，客戶端只套用廣播回來的事件。
      case 'MOB_EVENT': {
        if(!isActiveTeamPlayer(currentRoom, currentPlayer)) break;
        const mev = packet.payload;
        if(!mev || typeof mev !== 'object') break;
        if(!currentRoom.mobs) currentRoom.mobs = { alive:new Map(), cooldown:{}, spawnedKeys:new Set(), actedKeys:new Set(), nextId:1 };
        const M = currentRoom.mobs;
        const MOB_MAX_TOTAL = 4, MOB_MAX_PER_CITY = 2, MOB_RESPAWN_DELAY = 2;
        if(mev.op === 'SPAWN'){
          if(mev.hostile !== currentPlayer.team) break;                       // 只有「該暴民敵對的那一隊」能觸發
          if(typeof mev.city !== 'string' || mev.city.length > 24) break;
          if(!Number.isInteger(mev.q) || !Number.isInteger(mev.r) || !Number.isInteger(mev.turn)) break;
          const curTurn = currentRoom.turnCount || 1;
          if(Math.abs(mev.turn - curTurn) > 1) break;
          const sk = `${mev.turn}:${mev.city}`;
          if(M.spawnedKeys.has(sk)) break;                                    // 同城市同回合只生成一次（多位隊友同時請求也只會成立一次）
          if(M.alive.size >= MOB_MAX_TOTAL) break;
          let perCity = 0; for(const v of M.alive.values()) if(v.city === mev.city) perCity++;
          if(perCity >= MOB_MAX_PER_CITY) break;
          if(mev.turn < (M.cooldown[mev.city] || 0)) break;
          const id = M.nextId++;
          M.spawnedKeys.add(sk);
          M.alive.set(id, { city: mev.city, hostile: mev.hostile, q: mev.q, r: mev.r, born: mev.turn });
          const out = { op:'SPAWN', id, eid:`SPAWN:${id}`, turn:mev.turn, city:mev.city, hostile:mev.hostile, q:mev.q, r:mev.r };
          logReplayEvent(currentRoom, 'MOB_EVENT', out, currentPlayer.playerID);
          broadcastAll(currentRoom, { type:'MOB_EVENT', roomID, payload: out });
        } else if(mev.op === 'ACT'){
          // 暴民行動：只有「該暴民所敵對的那一隊」能請求；每隻每回合只成立一次；一次最多移動 2 格
          const m = M.alive.get(mev.id);
          if(!m || m.hostile !== currentPlayer.team) break;
          if(!Number.isInteger(mev.q) || !Number.isInteger(mev.r) || !Number.isInteger(mev.turn)) break;
          if(Math.abs(mev.turn - (currentRoom.turnCount || 1)) > 1) break;
          const ak = `${mev.id}:${mev.turn}`;
          if(M.actedKeys.has(ak)) break;
          const dq = mev.q - m.q, dr = mev.r - m.r;
          if((Math.abs(dq) + Math.abs(dr) + Math.abs(dq + dr)) / 2 > 2) break;
          let hit = null;
          const h = mev.hit;
          if(h && typeof h === 'object'){
            if(h.kind === 'DEPOT' && Number.isInteger(h.q) && Number.isInteger(h.r)) hit = { kind:'DEPOT', q:h.q, r:h.r };
            else if(h.kind === 'UNIT' && (typeof h.uid === 'string' || Number.isFinite(h.uid)) && String(h.uid).length <= 40 && ['ROADBLOCK','FOOD','FUEL','DESERT'].includes(h.effect)) hit = { kind:'UNIT', uid:h.uid, effect:h.effect };
          }
          M.actedKeys.add(ak);
          m.q = mev.q; m.r = mev.r;
          const out = { op:'ACT', id:mev.id, eid:`ACT:${ak}`, turn:mev.turn, q:mev.q, r:mev.r, hit };
          logReplayEvent(currentRoom, 'MOB_EVENT', out, currentPlayer.playerID);
          broadcastAll(currentRoom, { type:'MOB_EVENT', roomID, payload: out });
        } else if(mev.op === 'PERSUADE'){
          // 勸導（心戰車）：同一隻暴民累計 2 次就解散；同一回合同一心戰車對同一隻只算一次
          const m = M.alive.get(mev.id);
          if(!m) break;
          if(!Number.isInteger(mev.turn) || Math.abs(mev.turn - (currentRoom.turnCount || 1)) > 1) break;
          const pk = `${mev.id}:${mev.turn}:${String(mev.uid).slice(0, 40)}`;
          if(!M.persuadeKeys) M.persuadeKeys = new Set();
          if(M.persuadeKeys.has(pk)) break;
          M.persuadeKeys.add(pk);
          let cells = [];
          if(Array.isArray(mev.cells)){
            for(const t of mev.cells.slice(0, 60)){
              if(Array.isArray(t) && Number.isInteger(t[0]) && Number.isInteger(t[1]) && Number.isFinite(t[2]) && t[2] >= 0 && t[2] <= 100) cells.push([t[0], t[1], t[2]]);
            }
          }
          m.calm = (m.calm || 0) + 1;
          const turn = currentRoom.turnCount || 1;
          const dissolved = m.calm >= 2;
          if(dissolved){ M.alive.delete(mev.id); M.cooldown[m.city] = turn + MOB_RESPAWN_DELAY; }
          const out = { op:'PERSUADE', id:mev.id, eid:`PERSUADE:${pk}`, turn, count:m.calm, dissolved, cells };
          logReplayEvent(currentRoom, 'MOB_EVENT', out, currentPlayer.playerID);
          broadcastAll(currentRoom, { type:'MOB_EVENT', roomID, payload: out });
        } else if(mev.op === 'KILL'){
          const m = M.alive.get(mev.id);
          if(!m) break;                                                       // 已被殺或不存在：忽略（兩人同時擊殺只會成立一次）
          let cells = [];
          if(Array.isArray(mev.cells)){
            for(const t of mev.cells.slice(0, 60)){
              if(Array.isArray(t) && Number.isInteger(t[0]) && Number.isInteger(t[1]) && Number.isFinite(t[2]) && t[2] >= 0 && t[2] <= 100) cells.push([t[0], t[1], t[2]]);
            }
          }
          const turn = currentRoom.turnCount || 1;
          M.alive.delete(mev.id);
          M.cooldown[m.city] = turn + MOB_RESPAWN_DELAY;
          const out = { op:'KILL', id:mev.id, eid:`KILL:${mev.id}`, turn, cells };
          logReplayEvent(currentRoom, 'MOB_EVENT', out, currentPlayer.playerID);
          broadcastAll(currentRoom, { type:'MOB_EVENT', roomID, payload: out });
        }
        break;
      }

      case 'REQUEST_MOBS':
        // 晚加入／斷線重連：送「目前存活暴民」的完整清單（含最新位置），客戶端直接取代本地清單；
        // 不補送過去的行動／破壞事件，避免重複套用傷害
        if(currentRoom.mobs){
          const mobs = [];
          for(const [id, v] of currentRoom.mobs.alive) mobs.push({ id, q:v.q, r:v.r, city:v.city, hostile:v.hostile, born:v.born, calm:v.calm||0 });
          ws.send(JSON.stringify({ type:'MOB_EVENT', roomID, payload:{ op:'SYNC', mobs } }));
        }
        break;

      case 'REQUEST_REFUGEES':
        // 晚加入/重新連線的玩家要求補課：把目前所有災民事件依序補送（走批次佇列）
        if(currentRoom.refugeeEvents){
          for(const rev of currentRoom.refugeeEvents){
            _enqueue(ws, { type: 'REFUGEE_EVENT', roomID, payload: rev });
          }
          console.log(`[Refugee] 推送 ${currentRoom.refugeeEvents.length} 筆災民事件給玩家${currentPlayer.playerID}（批次佇列）`);
        }
        break;

      case 'LOGISTICS_SNAPSHOT':
        // 賽後分析用後勤真相快照：只寫進回放紀錄，「絕對不」broadcast 給任何人，
        // 確保正式對戰當下敵方依然看不到彼此的彈藥/油料/人力（安全機制不變）
        logReplayEvent(currentRoom, 'LOGISTICS_SNAPSHOT', packet.payload, currentPlayer.playerID);

        // 同時快取每個單位「最新一次」的後勤數據，供本人斷線重連時要回來
        // （只給本人，見下方 JOIN 重連流程的過濾邏輯，不會外流給其他玩家）
        if(!currentRoom.unitLogistics) currentRoom.unitLogistics = {};
        if(Array.isArray(packet.payload?.units)){
          for(const u of packet.payload.units){
            if(u && u.uid) currentRoom.unitLogistics[u.uid] = u;
          }
        }
        break;

      case 'END_TURN':
        // ── IGO-UGO：不是你的陣營在動，這顆 END_TURN 不算數 ──
        if(!isActiveTeamPlayer(currentRoom, currentPlayer)){
          console.warn(`[Turn] 玩家${currentPlayer.playerID}（${currentPlayer.team}）非行動陣營（${currentRoom.activeTeam}），忽略 END_TURN`);
          break;
        }

        if(!currentRoom.endedPlayers) currentRoom.endedPlayers = new Set();
        currentRoom.endedPlayers.add(currentPlayer.playerID);

        // 只算「目前行動陣營」的人數，不是全房間人數
        const activeTeamCount = currentRoom.activeTeam
          ? Array.from(currentRoom.players.values()).filter(p => p.team === currentRoom.activeTeam).length
          : currentRoom.players.size;

        console.log(`[Turn] 玩家${currentPlayer.playerID}（${currentPlayer.team}）結束回合 ${currentRoom.endedPlayers.size}/${activeTeamCount}`);
        logReplayEvent(currentRoom, 'END_TURN', { playerID: currentPlayer.playerID, team: currentPlayer.team }, currentPlayer.playerID);

        // 通知所有人目前進度
        broadcastAll(currentRoom, {
          type: 'PLAYER_END_TURN',
          roomID,
          payload: {
            playerID:   currentPlayer.playerID,
            endedCount: currentRoom.endedPlayers.size,
            totalCount: activeTeamCount,
            activeTeam: currentRoom.activeTeam,
          }
        });

        // 該陣營全員結束 → 換對方陣營行動（藍軍動完才是完整一回合，見 advanceToNextTeam）
        if(currentRoom.endedPlayers.size >= activeTeamCount){
          advanceToNextTeam(currentRoom, roomID, false);
        }
        break;

      case 'DEV_SKIP_TURN':
        // ── 開發者模式測試工具：不管目前是誰的陣營、也不管對方有沒有真的送出
        //    END_TURN，直接強制推進到下一個陣營。用途是測試連線版時不必開兩個
        //    分頁扮演對方、也不用真的等對方玩家操作完畢。
        console.log(`[DevMode] 房間 ${roomID}：玩家${currentPlayer.playerID}（${currentPlayer.team}）使用開發者模式強制跳過回合`);
        logReplayEvent(currentRoom, 'DEV_SKIP_TURN', { playerID: currentPlayer.playerID, team: currentPlayer.team }, currentPlayer.playerID);
        advanceToNextTeam(currentRoom, roomID, true);
        break;

      default:
        console.log(`[Server] 未知封包類型：${type}`);
    }
  }

  // ── 斷線處理 ───────────────────────────────────────
  ws.on('close', function () {
    if (currentRoom && currentPlayer) {
      currentRoom.players.delete(ws);
      const livePlayerCount = Array.from(currentRoom.players.values()).filter(p => p.role !== 'SPECTATOR').length;
      const liveSpecCount   = currentRoom.players.size - livePlayerCount;
      console.log(`[Leave] ${currentPlayer.name || '玩家'} 離線，房間剩 ${livePlayerCount} 玩家 + ${liveSpecCount} 觀察者`);
      logReplayEvent(currentRoom, 'PLAYER_LEFT', { playerID: currentPlayer.playerID }, currentPlayer.playerID);

      if(!currentPlayer._kicked) broadcast(currentRoom, {
        type: 'PLAYER_LEFT',
        payload: {
          playerID:       currentPlayer.playerID,
          name:           currentPlayer.name,
          role:           currentPlayer.role || 'PLAYER',
          playerCount:    livePlayerCount,
          spectatorCount: liveSpecCount,
        }
      });

      // 房主離線：寬限 20 秒（給斷線重連），逾時仍沒回來就轉移給其他人（優先觀察者）
      if(currentRoom.hostPID === currentPlayer.playerID && currentRoom.players.size > 0 && !currentPlayer._kicked){
        const hRoom = currentRoom, hPID = currentPlayer.playerID;
        if(hRoom._hostTimer) clearTimeout(hRoom._hostTimer);
        hRoom._hostTimer = setTimeout(() => {
          hRoom._hostTimer = null;
          if(hRoom.hostPID !== hPID) return;
          for(const p of hRoom.players.values()){ if(p.playerID === hPID) return; }   // 已回來
          transferHost(hRoom);
        }, 20000);
      }

      // 房間空了就清除，並關閉該房間的回放紀錄檔
      if (currentRoom.players.size === 0) {
        if(currentRoom._hostTimer){ clearTimeout(currentRoom._hostTimer); currentRoom._hostTimer = null; }
        clearTurnTimer(currentRoom);
        _closeReplayLog(currentRoom);
        for (const [id, r] of rooms) {
          if (r === currentRoom) { rooms.delete(id); console.log(`[Room] 房間已清除`); break; }
        }
      }
    }
    console.log(`[Disconnect] 目前總連線數：${wss.clients.size}`);
  });

  ws.on('error', function (err) {
    console.error('[WS Error]', err.message);
  });
});

// ── 輔助：設定房主並廣播 ──────────────────────────
function setRoomHost(room, roomID, newPID, reason){
  room.hostPID = newPID;
  console.log(`[Host] 房間 ${roomID} 房主改為 PID ${newPID}（${reason}）`);
  logReplayEvent(room, 'HOST_CHANGED', { hostPID: newPID, reason }, newPID);
  broadcastAll(room, { type:'HOST_CHANGED', roomID, payload:{ hostPID: newPID, reason } });
}
// ── 輔助：房主離線後自動轉移（優先觀察者，其次最早加入的玩家）──
function transferHost(room){
  const list = Array.from(room.players.values()).sort((a,b) => a.playerID - b.playerID);
  const next = list.find(p => p.role === 'SPECTATOR') || list[0];
  if(next) setRoomHost(room, getRoomID(room), next.playerID, 'HOST_OFFLINE');
}

// ── 輔助：取得房間 ID ──────────────────────────────
function getRoomID(targetRoom) {
  for (const [id, r] of rooms) { if (r === targetRoom) return id; }
  return null;
}