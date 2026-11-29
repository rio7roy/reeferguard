const { Kafka, logLevel } = require('kafkajs');

const kafka = new Kafka({
  clientId: 'mitochondria_reefer_gen',
  brokers: [process.env.KAFKA_BROKER],
  ssl: false, // SASL_PLAINTEXT, so no TLS
  sasl: {
    mechanism: 'scram-sha-512',
    username: process.env.KAFKA_USERNAME,
    password: process.env.KAFKA_PASSWORD,
  },
  logLevel: logLevel.WARN,
  retry: { initialRetryTime: 500, retries: 12 },
});

const TOPIC = process.env.KAFKA_TOPIC; // mitochondria_raw_telemetry

// Seeded PRNG so every run is repeatable
function mulberry32(seed) {
  return () => {
    seed |= 0; seed = (seed + 0x6D2B79F5) | 0;
    let t = Math.imul(seed ^ (seed >>> 15), 1 | seed);
    t = (t + Math.imul(t ^ (t >>> 7), 61 | t)) ^ t;
    return ((t ^ (t >>> 14)) >>> 0) / 4294967296;
  };
}
const rand = mulberry32(42);

const SETPOINT = 2;   // target cargo temp, C
const AMBIENT = 32;   // hot afternoon, C
const trucks = [1, 2, 3, 4].map((n) => ({ id: `truck-${n}`, temp: SETPOINT, door: false }));

let tick = 0;
function step() {
  tick += 1;
  return trucks.map((t) => {
    // Normal stops: door opens briefly now and then
    if (!t.door && rand() < 0.02) t.door = 'brief';
    else if (t.door === 'brief' && rand() < 0.4) t.door = false;

    // Scenario: truck-4's door sticks open from tick 60 on
    const stuck = t.id === 'truck-4' && tick >= 60;
    const open = stuck || !!t.door;

    // Simple thermal model: heat leaks in faster with the door open,
    // and the compressor pulls temp back toward setpoint
    const leak = (open ? 0.06 : 0.004) * (AMBIENT - t.temp);
    const cooling = 0.03 * (t.temp - SETPOINT);
    t.temp += leak - cooling + (rand() - 0.5) * 0.02;

    return {
      truckId: t.id,
      ts: new Date().toISOString(),
      tick,
      cargoTempC: Number(t.temp.toFixed(2)),
      setpointC: SETPOINT,
      ambientC: AMBIENT,
      doorOpen: open,
    };
  });
}

async function run() {
  const producer = kafka.producer();
  producer.on(producer.events.DISCONNECT, () => console.warn('producer disconnected'));
  await producer.connect();
  console.log('connected, producing to', TOPIC);
  setInterval(async () => {
    try {
      const msgs = step().map((m) => ({ key: m.truckId, value: JSON.stringify(m) }));
      await producer.send({ topic: TOPIC, messages: msgs });
    } catch (e) {
      console.error('send failed', e.message);
    }
  }, 1000);
}

// Retry the whole startup if Kafka is unavailable
(async function main() {
  for (let attempt = 1; ; attempt++) {
    try { await run(); return; }
    catch (e) {
      console.error(`startup attempt ${attempt} failed:`, e.message);
      await new Promise((r) => setTimeout(r, Math.min(30000, 1000 * attempt)));
    }
  }
})();
