// Loudness and three sound bands of a stretch of speech: what the bonfire's mouths move by. The
// audio itself is never kept or sent. Same maths as makeBandMeter in RetroCharacterMaker's
// src/mouthShapes.js, whose mouth shapes were tuned on these numbers: change both or neither.
export const BANDS = { low: [150, 900], mid: [1200, 3200], hiss: [4000, 8000] };

export function createVoiceMeter(sampleRate) {
  const pole = (f) => 1 - Math.exp((-2 * Math.PI * f) / sampleRate);
  const aLow = pole(BANDS.low[1]);
  const aMidLo = pole(BANDS.mid[0]);
  const aMidHi = pole(BANDS.mid[1]);
  const aHiss = pole(BANDS.hiss[0]);
  let yLow = 0, yMidLo = 0, yMidHi = 0, yHiss = 0;
  let low = 0, mid = 0, hiss = 0, sum = 0, n = 0;
  return {
    // 16-bit stereo, mixed to mono
    feed(pcm) {
      for (let i = 0; i + 3 < pcm.length; i += 4) {
        const x = (pcm.readInt16LE(i) + pcm.readInt16LE(i + 2)) / 65536;
        yLow += aLow * (x - yLow);
        yMidLo += aMidLo * (x - yMidLo);
        yMidHi += aMidHi * (x - yMidLo - yMidHi);
        yHiss += aHiss * (x - yHiss);
        low += yLow * yLow;
        mid += yMidHi * yMidHi;
        hiss += (x - yHiss) ** 2;
        sum += x * x;
        n++;
      }
    },
    take() {
      const out = { rms: Math.sqrt(sum / Math.max(1, n)), low, mid, hiss };
      low = mid = hiss = sum = n = 0;
      return out;
    },
  };
}
