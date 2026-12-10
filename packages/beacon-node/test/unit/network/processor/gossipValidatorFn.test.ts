import {TopicValidatorResult} from "@libp2p/gossipsub";
import {describe, expect, it, vi} from "vitest";
import {createBeaconConfig} from "@lodestar/config";
import {config as defaultConfig} from "@lodestar/config/default";
import {pubkeyCache} from "@lodestar/native/pubkeys";
import {ForkName} from "@lodestar/params";
import {ssz} from "@lodestar/types";
import {BlsSingleThreadVerifier} from "../../../../src/chain/bls/singleThread.js";
import {
  AttestationError,
  AttestationErrorCode,
  BlockErrorCode,
  GossipAction,
  GossipErrorCode,
  VoluntaryExitErrorCode,
} from "../../../../src/chain/errors/index.js";
import {ChainEvent, ChainEventEmitter, IBeaconChain} from "../../../../src/chain/index.js";
import {SeenBlockProposers} from "../../../../src/chain/seenCache/seenBlockProposers.js";
import {Metrics} from "../../../../src/metrics/index.js";
import {INetworkCore} from "../../../../src/network/core/index.js";
import {NetworkEventBus} from "../../../../src/network/events.js";
import {GossipHandlers, GossipType} from "../../../../src/network/gossip/interface.js";
import {PeerAction} from "../../../../src/network/peers/index.js";
import {AggregatorTracker} from "../../../../src/network/processor/aggregatorTracker.js";
import {getGossipHandlers} from "../../../../src/network/processor/gossipHandlers.js";
import {
  getGossipValidatorBatchFn,
  getGossipValidatorFn,
  rejectPeerAction,
} from "../../../../src/network/processor/gossipValidatorFn.js";
import {ClockStopped} from "../../../mocks/clock.js";
import {getMockedLogger} from "../../../mocks/loggerMock.js";
import {getMockedBeaconChain} from "../../../mocks/mockedBeaconChain.js";

describe("rejectPeerAction", () => {
  it.each(Object.values(GossipType))("uses low tolerance for malformed SSZ on %s", (type) => {
    expect(rejectPeerAction(type, GossipErrorCode.INVALID_SERIALIZED_BYTES_ERROR_CODE)).toBe(
      PeerAction.LowToleranceError
    );
  });

  it.each([
    [GossipType.beacon_block, PeerAction.LowToleranceError],
    [GossipType.beacon_attestation, PeerAction.MidToleranceError],
    [GossipType.voluntary_exit, PeerAction.HighToleranceError],
  ] as const)("preserves the default penalty on %s", (type, action) => {
    expect(rejectPeerAction(type, GossipErrorCode.INVALID_SLOT)).toBe(action);
  });

  it.each([
    [GossipType.beacon_block, BlockErrorCode.PROPOSAL_SIGNATURE_INVALID],
    [GossipType.beacon_attestation, AttestationErrorCode.INVALID_SIGNATURE],
    [GossipType.voluntary_exit, VoluntaryExitErrorCode.INVALID_SIGNATURE],
  ] as const)("preserves fatal signature penalties on %s", (type, code) => {
    expect(rejectPeerAction(type, code)).toBe(PeerAction.Fatal);
  });
});

describe("batch gossip validation metrics", () => {
  it("counts each accepted message of a batch by topic", async () => {
    const networkProcessor = {
      gossipValidationAccept: {inc: vi.fn()},
      gossipValidationIgnore: {inc: vi.fn()},
      gossipAttestationIgnoreByReason: {inc: vi.fn()},
    };
    const ignore = new AttestationError(GossipAction.IGNORE, {
      code: AttestationErrorCode.ATTESTATION_ALREADY_KNOWN,
      targetEpoch: 0,
      validatorIndex: 0,
    });
    const handlers = {[GossipType.beacon_attestation]: async () => [null, null, ignore]};
    const validator = getGossipValidatorBatchFn(
      handlers as unknown as GossipHandlers,
      {
        config: createBeaconConfig(defaultConfig, new Uint8Array(32)),
        logger: getMockedLogger(),
        metrics: {networkProcessor} as unknown as Metrics,
        core: {} as unknown as INetworkCore,
      },
      vi.fn()
    );
    const message = {
      topic: {type: GossipType.beacon_attestation, boundary: {fork: ForkName.electra, epoch: 0}, subnet: 0},
      msg: {type: "unsigned", topic: GossipType.beacon_attestation, data: new Uint8Array()},
      propagationSource: "16Uiu2HAmBatchPeer",
      clientAgent: "test",
      clientVersion: "test",
      seenTimestampSec: 0,
      msgSlot: 0,
    } as const;

    expect(await validator([message, message, message])).toEqual([
      TopicValidatorResult.Accept,
      TopicValidatorResult.Accept,
      TopicValidatorResult.Ignore,
    ]);
    const topic = {topic: GossipType.beacon_attestation};
    expect(networkProcessor.gossipValidationAccept.inc.mock.calls).toEqual([[topic], [topic]]);
  });
});

describe("gossip SSZ rejection", () => {
  it.each([GossipType.beacon_aggregate_and_proof, GossipType.voluntary_exit] as const)(
    "reports malformed %s once with low tolerance without marking the peer fatal",
    async (type) => {
      const reportPeer = vi.fn();
      const onFatalPeer = vi.fn();
      const modules = {
        chain: getMockedBeaconChain(),
        config: createBeaconConfig(defaultConfig, new Uint8Array(32)),
        logger: getMockedLogger(),
        metrics: null,
        core: {reportPeer} as unknown as INetworkCore,
        events: new NetworkEventBus(),
        aggregatorTracker: new AggregatorTracker(),
      };
      const validator = getGossipValidatorFn(getGossipHandlers(modules, {}), modules, onFatalPeer);
      const propagationSource = "16Uiu2HAmInvalidSszPeer";
      const data =
        type === GossipType.beacon_aggregate_and_proof
          ? ssz.phase0.SignedAggregateAndProof.serialize(ssz.phase0.SignedAggregateAndProof.defaultValue())
          : new Uint8Array();
      if (type === GossipType.beacon_aggregate_and_proof) {
        // Preserve the permitted byte length but corrupt the first variable-field offset.
        new DataView(data.buffer, data.byteOffset, data.byteLength).setUint32(0, 0, true);
      }

      expect(
        await validator({
          topic: {type, boundary: {fork: ForkName.phase0, epoch: 0}},
          msg: {type: "unsigned", topic: type, data},
          propagationSource,
          clientAgent: "test",
          clientVersion: "test",
          seenTimestampSec: 0,
          msgSlot: null,
        })
      ).toBe(TopicValidatorResult.Reject);
      expect(reportPeer).toHaveBeenCalledExactlyOnceWith(
        propagationSource,
        PeerAction.LowToleranceError,
        GossipErrorCode.INVALID_SERIALIZED_BYTES_ERROR_CODE
      );
      expect(onFatalPeer).not.toHaveBeenCalled();
    }
  );
});

describe("unknown parent gossip block", () => {
  it("rejects a proposer index outside the pubkey cache with low tolerance", async () => {
    const config = createBeaconConfig(defaultConfig, new Uint8Array(32));
    const reportPeer = vi.fn();
    const onFatalPeer = vi.fn();
    const bls = new BlsSingleThreadVerifier({metrics: null});
    const verifySignatureSets = vi.spyOn(bls, "verifySignatureSets");
    const emitter = new ChainEventEmitter();
    const onUnknownParent = vi.fn();
    emitter.on(ChainEvent.blockUnknownParent, onUnknownParent);
    const chain = {
      config,
      clock: new ClockStopped(1),
      forkChoice: {
        getFinalizedCheckpoint: () => ({epoch: 0}),
        getBlockHexDefaultStatus: () => null,
        hasBlockHexUnsafe: () => false,
      },
      seenBlockProposers: new SeenBlockProposers(),
      seenBlockInputCache: {
        isVerifiedProposerSignature: () => false,
        markValidatingBlock: vi.fn(),
        unmarkValidatingBlock: vi.fn(),
      },
      pubkeyCache,
      bls,
      emitter,
      processProposerEquivocation: vi.fn(),
    } as unknown as IBeaconChain;
    const modules = {
      chain,
      config,
      logger: getMockedLogger(),
      metrics: null,
      core: {reportPeer} as unknown as INetworkCore,
      events: new NetworkEventBus(),
      aggregatorTracker: new AggregatorTracker(),
    };
    const validator = getGossipValidatorFn(getGossipHandlers(modules, {}), modules, onFatalPeer);
    const propagationSource = "16Uiu2HAmUnknownProposerPeer";
    const signedBlock = ssz.phase0.SignedBeaconBlock.defaultValue();
    signedBlock.message.slot = 1;
    signedBlock.message.proposerIndex = pubkeyCache.size;

    expect(
      await validator({
        topic: {type: GossipType.beacon_block, boundary: {fork: ForkName.phase0, epoch: 0}},
        msg: {
          type: "unsigned",
          topic: GossipType.beacon_block,
          data: ssz.phase0.SignedBeaconBlock.serialize(signedBlock),
        },
        propagationSource,
        clientAgent: "test",
        clientVersion: "test",
        seenTimestampSec: 0,
        msgSlot: null,
      })
    ).toBe(TopicValidatorResult.Reject);
    expect(reportPeer).toHaveBeenCalledExactlyOnceWith(
      propagationSource,
      PeerAction.LowToleranceError,
      BlockErrorCode.UNKNOWN_PROPOSER
    );
    expect(onFatalPeer).not.toHaveBeenCalled();
    expect(verifySignatureSets).not.toHaveBeenCalled();
    expect(onUnknownParent).not.toHaveBeenCalled();
  });
});
