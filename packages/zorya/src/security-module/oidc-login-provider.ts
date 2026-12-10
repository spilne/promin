import { createRemoteJWKSet, customFetch, errors, jwtVerify } from "jose";
import { SystemWallClock, type WallClock } from "@promin/workflow";
import { z } from "zod";
import type { DashboardLoginIdentity, DashboardLoginProvider } from "../server/security/index.ts";

const DiscoverySchema = z.object({
  issuer: z.string().url(),
  authorization_endpoint: z.string().url(),
  token_endpoint: z.string().url(),
  jwks_uri: z.string().url(),
});

const TokenResponseSchema = z.object({ id_token: z.string().min(1) });
const IdentityClaimsSchema = z.object({
  sub: z.string().min(1),
  email: z.string().min(1),
  email_verified: z.boolean(),
});
const FORCED_JWKS_REFRESH_INTERVAL_MS = 30_000;

export interface OidcLoginProviderConfig {
  readonly id?: string;
  readonly issuer: string;
  readonly clientId: string;
  readonly clientSecret: string;
  readonly fetch?: typeof fetch;
  readonly clock?: WallClock;
  /** ID-token claim containing a string array of provider groups. */
  readonly groupsClaim?: string;
  /** Provider-specific membership check, such as Google Admin or an IdP directory API. */
  readonly revalidateIdentity?: (identity: DashboardLoginIdentity) => Promise<boolean>;
  /** Additional exact token issuer values accepted after discovery stays pinned to `issuer`. */
  readonly acceptedTokenIssuers?: ReadonlyArray<string>;
}

export type GoogleLoginProviderConfig = Omit<OidcLoginProviderConfig, "issuer" | "groupsClaim">;

/** Google OpenID Connect preset. Google does not emit Workspace groups in its ID token. */
export function googleLoginProvider(config: GoogleLoginProviderConfig): DashboardLoginProvider {
  return oidcLoginProvider({
    ...config,
    id: config.id ?? "google",
    issuer: "https://accounts.google.com",
    acceptedTokenIssuers: ["https://accounts.google.com", "accounts.google.com"],
  });
}

/** Generic authorization-code OIDC provider with PKCE and verified ID tokens. */
export function oidcLoginProvider(config: OidcLoginProviderConfig): DashboardLoginProvider {
  const id = config.id ?? "oidc";
  const issuer = config.issuer;
  const acceptedTokenIssuers = [...new Set(config.acceptedTokenIssuers ?? [issuer])];
  if (!acceptedTokenIssuers.includes(issuer) || acceptedTokenIssuers.some((value) => !value)) {
    throw new TypeError("acceptedTokenIssuers must include the configured issuer");
  }
  const fetcher = config.fetch ?? fetch;
  const clock = config.clock ?? SystemWallClock;
  let discoveryPromise: Promise<z.infer<typeof DiscoverySchema>> | undefined;
  let jwksPromise: Promise<ReturnType<typeof refreshableRemoteJwks>> | undefined;

  const discovery = async () => {
    const pending = (discoveryPromise ??= (async () => {
      const metadata = await fetchJson({
        fetcher,
        url: discoveryUrl(issuer),
        schema: DiscoverySchema,
        label: "OIDC discovery",
      });
      if (metadata.issuer !== issuer) {
        throw new Error("OIDC discovery issuer does not match configured issuer");
      }
      return metadata;
    })());
    try {
      return await pending;
    } catch (error) {
      if (discoveryPromise === pending) discoveryPromise = undefined;
      throw error;
    }
  };

  const verifier = async () => {
    const pending = (jwksPromise ??= (async () => {
      const metadata = await discovery();
      return refreshableRemoteJwks({
        url: new URL(metadata.jwks_uri),
        fetcher,
        clock,
      });
    })());
    try {
      return await pending;
    } catch (error) {
      if (jwksPromise === pending) jwksPromise = undefined;
      throw error;
    }
  };

  const provider: DashboardLoginProvider = {
    id,
    authorizationUrl: async (params) => {
      const metadata = await discovery();
      const url = new URL(metadata.authorization_endpoint);
      url.searchParams.set("response_type", "code");
      url.searchParams.set("client_id", config.clientId);
      url.searchParams.set("redirect_uri", params.redirectUri);
      url.searchParams.set("scope", "openid email");
      url.searchParams.set("state", params.state);
      url.searchParams.set("code_challenge", params.codeChallenge);
      url.searchParams.set("code_challenge_method", "S256");
      return url.toString();
    },
    exchange: async (params): Promise<DashboardLoginIdentity> => {
      const metadata = await discovery();
      const body = new URLSearchParams({
        grant_type: "authorization_code",
        code: params.code,
        redirect_uri: params.redirectUri,
        client_id: config.clientId,
        client_secret: config.clientSecret,
        code_verifier: params.codeVerifier,
      });
      const response = await fetcher(metadata.token_endpoint, {
        method: "POST",
        headers: { "content-type": "application/x-www-form-urlencoded" },
        body,
      });
      if (!response.ok) throw new Error(`OIDC token exchange failed (${response.status})`);
      const tokenResponse = TokenResponseSchema.parse(await response.json());
      const verified = await jwtVerify(tokenResponse.id_token, await verifier(), {
        issuer: acceptedTokenIssuers,
        audience: config.clientId,
        requiredClaims: ["exp"],
      });
      const claims = IdentityClaimsSchema.parse(verified.payload);
      const groups = readGroupsClaim(verified.payload, config.groupsClaim);
      return {
        issuer,
        subject: claims.sub,
        email: claims.email,
        emailVerified: claims.email_verified,
        ...(groups !== undefined && { groups }),
      };
    },
  };
  if (config.revalidateIdentity !== undefined) {
    return { ...provider, revalidateIdentity: config.revalidateIdentity };
  }
  return provider;
}

function readGroupsClaim(
  payload: Readonly<Record<string, unknown>>,
  claim: string | undefined,
): ReadonlyArray<string> | undefined {
  if (claim === undefined) return undefined;
  if (!claim || claim.length > 256) throw new TypeError("groupsClaim must be 1-256 characters");
  const value = payload[claim];
  if (value === undefined) return [];
  if (!Array.isArray(value) || value.length > 10_000) {
    throw new TypeError(`OIDC groups claim "${claim}" must be a string array`);
  }
  const groups = value.map((group) => {
    if (typeof group !== "string" || group.length === 0 || group.length > 256) {
      throw new TypeError(`OIDC groups claim "${claim}" must be a string array`);
    }
    return group;
  });
  return Object.freeze([...new Set(groups)]);
}

function refreshableRemoteJwks(params: {
  readonly url: URL;
  readonly fetcher: typeof fetch;
  readonly clock: WallClock;
}) {
  const remote = createRemoteJWKSet(params.url, {
    // Unknown-kid refreshes are budgeted below. Keep jose from performing an
    // additional automatic reload outside that provider-wide budget. Jose's
    // default cache age still periodically refreshes the set.
    cooldownDuration: Number.POSITIVE_INFINITY,
    [customFetch]: (url, options) => params.fetcher(url, options),
  });
  let nextForcedRefreshAt = 0;
  let forcedRefresh: Promise<void> | undefined;

  return async (...args: Parameters<typeof remote>): ReturnType<typeof remote> => {
    const hadFreshJwks = remote.jwks() !== undefined && remote.fresh;
    try {
      return await remote(...args);
    } catch (error) {
      if (!(error instanceof errors.JWKSNoMatchingKey)) throw error;

      const now = params.clock.currentTimeMs();
      if (!hadFreshJwks) {
        // The initial or periodic jose fetch already observed this unknown kid.
        // Suppress an immediate duplicate forced download.
        nextForcedRefreshAt = Math.max(nextForcedRefreshAt, now + FORCED_JWKS_REFRESH_INTERVAL_MS);
        throw error;
      }

      if (forcedRefresh) {
        await forcedRefresh;
      } else {
        if (now < nextForcedRefreshAt) throw error;
        // Reserve the single refresh before awaiting so concurrent and
        // attacker-chosen kids share one global provider budget.
        nextForcedRefreshAt = now + FORCED_JWKS_REFRESH_INTERVAL_MS;
        forcedRefresh = remote.reload().finally(() => {
          forcedRefresh = undefined;
        });
        await forcedRefresh;
      }
      return remote(...args);
    }
  };
}

function discoveryUrl(issuer: string): string {
  const base = issuer.endsWith("/") ? issuer : `${issuer}/`;
  return new URL(".well-known/openid-configuration", base).toString();
}

async function fetchJson<S extends z.ZodType>(params: {
  readonly fetcher: typeof fetch;
  readonly url: string;
  readonly schema: S;
  readonly label: string;
}): Promise<z.infer<S>> {
  const response = await params.fetcher(params.url);
  if (!response.ok) throw new Error(`${params.label} failed (${response.status})`);
  return params.schema.parse(await response.json());
}
