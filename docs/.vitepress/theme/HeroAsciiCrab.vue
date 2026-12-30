<script setup lang="ts">
import { computed, ref } from 'vue';
import { isMotionAllowed } from './motion';

type EvalOutcome = 'enabled' | 'nil' | 'error';

const cardRef = ref<HTMLElement | null>(null);
const outcome = ref<EvalOutcome>('enabled');

const OUTCOMES: Record<EvalOutcome, { symbol: string; label: string; latency: string }> = {
  enabled: { symbol: '✓', label: 'enabled', latency: '0.04ms' },
  nil: { symbol: '∅', label: 'nil', latency: '0.03ms' },
  error: { symbol: '✕', label: 'error', latency: '0.05ms' },
};

const current = computed(() => OUTCOMES[outcome.value]);

function cycleOutcome() {
  if (outcome.value === 'enabled') {
    outcome.value = 'nil';
  } else if (outcome.value === 'nil') {
    outcome.value = 'error';
  } else {
    outcome.value = 'enabled';
  }
}

function handlePointerMove(event: PointerEvent) {
  if (!isMotionAllowed()) return;
  const el = cardRef.value;
  if (!el) return;
  const rect = el.getBoundingClientRect();
  el.style.setProperty('--mx', `${(event.clientX - rect.left).toFixed(0)}px`);
  el.style.setProperty('--my', `${(event.clientY - rect.top).toFixed(0)}px`);
}
</script>

<template>
  <div
    ref="cardRef"
    class="hero-ascii-card"
    @pointermove="handlePointerMove"
  >
    <div class="hero-ascii-bar" aria-hidden="true">
      <span class="hero-ascii-title">sema<abbr class="card-ff" title="Feature Flag">FF</abbr>ore :: relay</span>
      <span class="hero-ascii-live">
        <span class="hero-ascii-live-dot" />
        OFREP READY
      </span>
    </div>

    <div class="hero-flag-stage">
      <svg
        class="hero-emblem-svg"
        viewBox="-365 -170 1810 1055"
        width="1810"
        height="1055"
        role="img"
        aria-label="Ferris the Rust crab gripping amber and teal Semaphore signal flags"
      >
        <g fill="none" stroke="var(--hero-reticle)" stroke-width="3">
          <circle cx="532" cy="342" r="445" />
          <circle cx="532" cy="342" r="355" />
          <circle cx="532" cy="342" r="265" stroke-dasharray="10 16" />
        </g>
        <!-- Raised waving arms (strictly 2 claws total) -->
        <path d="M 142,424 Q 4,462 -37.5,325.7" fill="none" stroke="var(--hero-crab-body)" stroke-width="62" stroke-linecap="round" />
        <path d="M 926,418 Q 1068,426 1099.5,284.7" fill="none" stroke="var(--hero-crab-body)" stroke-width="62" stroke-linecap="round" />
        <!-- Official CC0 Cuddly Ferris base body, dark underside, back legs -->
        <path d="M525.403,293.05C393.77,293.05 274.175,308.875 185.633,334.665L185.633,554.963C274.175,580.753 393.77,596.577 525.403,596.577C676.06,596.577 810.938,575.848 901.537,543.175L901.537,346.457C810.938,313.781 676.06,293.05 525.403,293.05Z" fill="var(--hero-crab-shade)" />
        <path d="M907.423,492.442C903.566,481.779 902.794,468.288 906.062,455.28C911.912,431.991 928.483,419.082 943.075,426.447C946.693,428.274 949.849,431.178 952.462,434.865C952.701,434.864 952.94,434.865 953.177,434.881C953.177,434.881 997.729,487.987 956.49,550.884C955.595,554.453 879.956,642.602 862.447,645.408C850.987,647.244 877.338,555.41 907.423,492.442Z" fill="var(--hero-crab-shade)" />
        <path d="M176.479,482.021C181.779,472.391 183.637,459.233 180.696,445.596C175.43,421.18 156.786,404.486 139.054,408.311C134.656,409.259 130.729,411.383 127.388,414.409C127.106,414.351 126.824,414.296 126.543,414.256C126.543,414.256 70.251,456.208 114.486,528.18C115.291,531.921 198.337,637.018 218.797,643.943C232.188,648.475 207.55,551.418 176.479,482.021Z" fill="var(--hero-crab-shade)" />
        <!-- Spiky scalloped shell -->
        <path d="M993.119,412.903C992.239,409.839 991.363,406.777 990.457,403.741L1021.14,359.29C1024.27,354.768 1024.91,348.892 1022.87,343.735C1020.83,338.605 1016.38,334.925 1011.11,334.025L959.224,325.22C957.216,321.118 955.108,317.078 952.994,313.07L974.791,263.167C977.034,258.08 976.56,252.172 973.588,247.559C970.627,242.923 965.598,240.215 960.239,240.426L907.583,242.339C904.856,238.789 902.087,235.271 899.261,231.818L911.362,178.328C912.587,172.895 911.04,167.21 907.259,163.264C903.497,159.332 898.03,157.705 892.833,158.981L841.544,171.589C838.223,168.654 834.845,165.756 831.43,162.916L833.278,108.002C833.476,102.443 830.885,97.161 826.434,94.077C821.988,90.973 816.341,90.504 811.478,92.811L763.631,115.558C759.777,113.348 755.903,111.158 751.987,109.041L743.532,54.926C742.675,49.444 739.147,44.788 734.206,42.661C729.283,40.523 723.638,41.213 719.315,44.469L676.656,76.476C672.456,75.08 668.237,73.743 663.964,72.465L645.578,21.148C643.708,15.919 639.397,12.077 634.14,10.997C628.901,9.926 623.51,11.74 619.877,15.799L583.97,55.971C579.628,55.471 575.285,55.015 570.927,54.639L543.204,7.926C540.394,3.194 535.434,0.314 530.088,0.314C524.754,0.314 519.784,3.194 516.998,7.926L489.265,54.639C484.907,55.015 480.543,55.471 476.209,55.971L440.299,15.799C436.663,11.74 431.252,9.926 426.031,10.997C420.776,12.089 416.458,15.919 414.598,21.148L396.196,72.465C391.936,73.743 387.715,75.092 383.505,76.476L340.861,44.469C336.525,41.203 330.881,40.514 325.945,42.661C321.026,44.788 317.484,49.444 316.632,54.926L308.171,109.041C304.257,111.158 300.382,113.335 296.518,115.558L248.676,92.811C243.818,90.496 238.147,90.973 233.722,94.077C229.277,97.161 226.68,102.443 226.882,108.002L228.717,162.916C225.312,165.756 221.943,168.654 218.605,171.589L167.326,158.981C162.115,157.716 156.656,159.332 152.885,163.264C149.09,167.21 147.553,172.895 148.772,178.328L160.851,231.818C158.049,235.285 155.276,238.789 152.558,242.339L99.903,240.426C94.588,240.269 89.516,242.923 86.547,247.559C83.572,252.172 83.122,258.08 85.336,263.167L107.15,313.07C105.031,317.078 102.926,321.118 100.901,325.22L49.018,334.025C43.747,334.913 39.304,338.591 37.254,343.735C35.217,348.892 35.878,354.768 38.989,359.29L69.679,403.741C69.442,404.525 69.224,405.317 68.989,406.105L52.126,424.017L97.467,488.066C97.467,488.066 532.619,688.798 936.264,491.462C982.372,483.189 993.119,412.903 993.119,412.903Z" fill="var(--hero-crab-body)" />
        <!-- Glossy black oval eyes + bright white upper-left oval catchlights -->
        <path d="M608.303,376.759C608.303,376.759 656.46,324.03 704.618,376.759C704.618,376.759 742.458,447.071 704.618,482.222C704.618,482.222 642.701,531.439 608.303,482.222C608.303,482.222 567.024,443.55 608.303,376.759Z" fill="var(--hero-outline)" />
        <path d="M664.057,396.32C664.057,416.853 651.954,433.499 637.027,433.499C622.103,433.499 610,416.853 610,396.32C610,375.788 622.103,359.14 637.027,359.14C651.954,359.14 664.057,375.788 664.057,396.32Z" fill="var(--hero-crab-white)" />
        <path d="M393.365,362.361C393.365,362.361 475.973,325.785 498.519,407.423C498.519,407.423 522.137,502.577 430.682,507.948C430.682,507.948 314.06,485.486 393.365,362.361Z" fill="var(--hero-outline)" />
        <path d="M434.855,397.668C434.855,418.841 422.375,436.014 406.978,436.014C391.587,436.014 379.104,418.841 379.104,397.668C379.104,376.49 391.587,359.322 406.978,359.322C422.375,359.322 434.855,376.49 434.855,397.668Z" fill="var(--hero-crab-white)" />
        <!-- Front pointed legs -->
        <path d="M111.602,499.216C122.569,486.753 149.213,471.659 147.172,452.934C143.519,419.407 115.716,394.935 85.073,398.275C77.473,399.103 70.415,401.567 64.149,405.311C63.687,405.204 63.224,405.1 62.761,405.017C62.761,405.017 -40.87,455.89 18.197,557.674C18.754,562.811 136.045,713.342 168.985,724.805C190.544,732.307 149.074,596.165 111.602,499.216Z" fill="var(--hero-crab-body)" />
        <path d="M953.549,494.673C940.856,483.973 907.387,474.255 906.629,455.435C905.273,421.737 929.141,393.414 959.941,392.175C967.579,391.867 974.925,393.258 981.676,396.032C982.118,395.858 982.56,395.686 983.005,395.535C983.005,395.535 1093.03,430.486 1049.7,539.901C1049.91,545.064 956.232,711.317 925.355,727.536C905.146,738.151 930.861,596.105 953.549,494.673Z" fill="var(--hero-crab-body)" />
        <!-- Layer 1: Back claw palm + inner thumb finger behind each pole -->
        <g transform="translate(-32.0 265.0) rotate(-18.0) scale(-1 1)">
          <path d="M -14,62 C -48,54 -64,22 -60,-18 C -57,-48 -42,-78 -18,-80 C -2,-82 10,-62 12,-42 C 26,-56 50,-50 64,-24 C 80,6 76,46 52,64 C 32,78 4,70 -14,62 Z" fill="var(--hero-crab-body)" />
          <path d="M -16,-60 C -6,-56 8,-44 12,-28 L 12,50 C 0,56 -16,54 -24,42 C -30,14 -28,-36 -16,-60 Z" fill="var(--hero-crab-shade)" opacity="0.6" />
        </g>
        <g transform="translate(1094.0 224.0) rotate(18.0) scale(1 1)">
          <path d="M -14,62 C -48,54 -64,22 -60,-18 C -57,-48 -42,-78 -18,-80 C -2,-82 10,-62 12,-42 C 26,-56 50,-50 64,-24 C 80,6 76,46 52,64 C 32,78 4,70 -14,62 Z" fill="var(--hero-crab-body)" />
          <path d="M -16,-60 C -6,-56 8,-44 12,-28 L 12,50 C 0,56 -16,54 -24,42 C -30,14 -28,-36 -16,-60 Z" fill="var(--hero-crab-shade)" opacity="0.6" />
        </g>
        <!-- Layer 2: Flagpoles & diagonal-split flags sandwiched inside the grip -->
        <g transform="translate(-32.0 265.0) rotate(-18.0)">
          <g stroke-linejoin="round">
            <polygon points="0,-304 -192,-304 0,-112" fill="var(--hero-flag-green-1)" />
            <polygon points="0,-304 -96.0,-208.0 0,-112" fill="var(--hero-flag-teal-1)" />
            <polygon points="-192,-304 -192,-112 0,-112" fill="var(--hero-flag-dark)" />
            <rect x="-192" y="-304" width="192" height="192" fill="none" stroke="var(--hero-flag-edge)" stroke-width="6" />
          </g>
          <line x1="0" y1="76" x2="0" y2="-316" stroke="var(--hero-outline)" stroke-width="26" stroke-linecap="round" />
          <line x1="0" y1="76" x2="0" y2="-316" stroke="var(--hero-pole)" stroke-width="16" stroke-linecap="round" />
        </g>
        <g transform="translate(1094.0 224.0) rotate(18.0)">
          <g stroke-linejoin="round">
            <polygon points="0,-304 0,-112 192,-112" fill="var(--hero-flag-amber-1)" />
            <polygon points="0,-304 192,-304 192,-112" fill="var(--hero-flag-dark)" />
            <rect x="0" y="-304" width="192" height="192" fill="none" stroke="var(--hero-flag-edge)" stroke-width="6" />
          </g>
          <line x1="0" y1="76" x2="0" y2="-316" stroke="var(--hero-outline)" stroke-width="26" stroke-linecap="round" />
          <line x1="0" y1="76" x2="0" y2="-316" stroke="var(--hero-pole)" stroke-width="16" stroke-linecap="round" />
        </g>
        <!-- Layer 3: Outer pincer clamping cleanly across the front of each pole -->
        <g transform="translate(-32.0 265.0) rotate(-18.0) scale(-1 1)">
          <path d="M 56,52 C 76,28 74,-18 50,-38 C 28,-56 2,-36 -26,-26 C -44,-20 -46,8 -28,22 C -16,32 0,48 18,58 C 32,66 46,62 56,52 Z" fill="var(--hero-crab-body)" />
          <path d="M -28,-22 C -6,-26 16,-16 24,14 C 28,28 24,44 14,54" fill="none" stroke="var(--hero-crab-shade)" stroke-width="6.5" stroke-linecap="round" />
        </g>
        <g transform="translate(1094.0 224.0) rotate(18.0) scale(1 1)">
          <path d="M 56,52 C 76,28 74,-18 50,-38 C 28,-56 2,-36 -26,-26 C -44,-20 -46,8 -28,22 C -16,32 0,48 18,58 C 32,66 46,62 56,52 Z" fill="var(--hero-crab-body)" />
          <path d="M -28,-22 C -6,-26 16,-16 24,14 C 28,28 24,44 14,54" fill="none" stroke="var(--hero-crab-shade)" stroke-width="6.5" stroke-linecap="round" />
        </g>
      </svg>
    </div>

    <div class="hero-flag-footer">
      <span class="hero-flag-key">flag: <strong>checkout-v2</strong></span>
      <button
        type="button"
        class="hero-flag-outcome"
        :class="`is-${outcome}`"
        title="Click to cycle evaluation outcome"
        @click="cycleOutcome"
      >
        <span class="hero-flag-symbol" aria-hidden="true">{{ current.symbol }}</span>
        <span>{{ current.label }}</span>
        <span class="hero-flag-latency">{{ current.latency }}</span>
      </button>
    </div>
  </div>
</template>
