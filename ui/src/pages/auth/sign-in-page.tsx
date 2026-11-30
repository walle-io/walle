import { useQuery, useQueryClient } from "@tanstack/react-query";
import { useNavigate, useRouter, useSearch } from "@tanstack/react-router";
import { CircleAlert, KeyRound, LogIn } from "lucide-react";
import type { ChangeEvent, FormEvent } from "react";
import { useCallback, useId, useState } from "react";
import { ApiProblem } from "../../api/client";
import { Wordmark } from "../../app/wordmark";
import { meQuery } from "../../auth/me";
import type { AuthOptions } from "../../auth/session";
import {
  authOptionsQuery,
  browser,
  signInUrl,
  signInWithToken,
} from "../../auth/session";
import { Button } from "../../components/ui/button";
import { Card } from "../../components/ui/card";
import { Skeleton } from "../../components/ui/skeleton";

const DOCS_SESSIONS =
  'see "Sessions, cookies and CSRF" in the walle documentation (https://walle-io.github.io/walle/operations/web-ui/)';

const REFUSALS = {
  idp_unavailable:
    "The identity provider cannot be reached right now. Try again in a minute, and tell whoever runs walle if it keeps failing.",
  no_role:
    "Your account has no role in this walle. Ask a walle admin for access.",
  sign_in_failed:
    "Sign-in did not complete. Try again, and tell whoever runs walle if it keeps failing.",
} as const;

/** The token was accepted, but the follow-up `/me` had no session: the cookie was dropped. */
const COOKIE_DROPPED = `Signed in, but the browser did not keep the session cookie. Is a Secure cookie being sent over plain HTTP? For the cookie rules, ${DOCS_SESSIONS}.`;

const UNAVAILABLE = {
  disabled:
    "Token sign-in is turned off in this walle (api.ui.token_sign_in). Ask whoever runs walle how to sign in.",
  no_session: `Token sign-in needs an api.session section in the walle config; ${DOCS_SESSIONS}.`,
} as const;

function tokenError(error: unknown): string {
  if (error instanceof ApiProblem) {
    if (error.status === 401) {
      return "Token not accepted.";
    }
    if (error.status === 429) {
      const wait = error.retryAfter
        ? ` Try again in ${error.retryAfter} s.`
        : "";
      return `Too many attempts.${wait}`;
    }
    if (error.status === 404) {
      return "Token sign-in is turned off in this walle.";
    }
  }
  return "Could not sign in. Try again.";
}

function TokenForm({ returnTo }: { returnTo: string }) {
  const queryClient = useQueryClient();
  const router = useRouter();
  const fieldId = useId();
  const errorId = useId();
  const [token, setToken] = useState("");
  const [error, setError] = useState<string>();
  const [pending, setPending] = useState(false);

  const onChange = useCallback(
    (e: ChangeEvent<HTMLInputElement>) => setToken(e.target.value),
    []
  );
  const submit = useCallback(
    async (event: FormEvent) => {
      event.preventDefault();
      if (token === "" || pending) {
        return;
      }
      setPending(true);
      setError(undefined);
      try {
        await signInWithToken(token);
      } catch (e) {
        setToken("");
        setError(tokenError(e));
        setPending(false);
        return;
      }
      try {
        queryClient.clear();
        await queryClient.fetchQuery({ ...meQuery, staleTime: 0 });
        router.history.push(returnTo);
      } catch (e) {
        setToken("");
        setError(
          e instanceof ApiProblem && e.status === 401
            ? COOKIE_DROPPED
            : "Could not sign in. Try again."
        );
        setPending(false);
      }
    },
    [token, pending, queryClient, router, returnTo]
  );

  return (
    <form className="flex flex-col gap-3" onSubmit={submit}>
      <label className="text-sm font-medium" htmlFor={fieldId}>
        Token
      </label>
      <input
        aria-describedby={error ? errorId : undefined}
        aria-invalid={error ? true : undefined}
        autoComplete="off"
        className="border-line-strong bg-sunken h-9 rounded-md border px-3 font-mono text-sm"
        id={fieldId}
        onChange={onChange}
        spellCheck={false}
        type="password"
        value={token}
      />
      {error ? (
        <p className="text-failing text-sm" id={errorId} role="alert">
          {error}
        </p>
      ) : null}
      <Button pending={pending} type="submit" variant="secondary">
        <KeyRound aria-hidden="true" className="size-4" />
        Sign in with token
      </Button>
    </form>
  );
}

/** The sign-in choices `/auth/options` describes. */
function SignInChoices({
  options,
  returnTo,
}: {
  options: AuthOptions;
  returnTo: string;
}) {
  const navigate = useNavigate();
  const goHome = useCallback(() => {
    navigate({ to: "/" });
  }, [navigate]);
  const toIdp = useCallback(() => {
    browser.assign(signInUrl(returnTo));
  }, [returnTo]);
  const {
    oidc,
    token_sign_in: tokens,
    token_sign_in_unavailable: unavailable,
  } = options;
  // Without a session there is no form, and the overview would only send the user back here.
  const notice =
    !(tokens || oidc) && unavailable ? UNAVAILABLE[unavailable] : null;
  if (notice) {
    return (
      <p className="text-failing text-sm" role="alert">
        {notice}
      </p>
    );
  }
  if (!(oidc || tokens)) {
    return (
      <div className="flex flex-col items-start gap-3">
        <p className="text-muted text-sm">
          This walle does not use a sign-in page: access is decided before the
          request reaches it.
        </p>
        <Button onClick={goHome}>Go to overview</Button>
      </div>
    );
  }
  return (
    <div className="flex flex-col gap-5">
      {oidc ? (
        <Button onClick={toIdp} variant="primary">
          <LogIn aria-hidden="true" className="size-4" />
          Sign in with {oidc.display_name}
        </Button>
      ) : null}
      {tokens ? <TokenForm returnTo={returnTo} /> : null}
    </div>
  );
}

/** Sign-in: the identity provider button and/or a token form, per `/auth/options`. */
export function SignInPage() {
  const { return_to, error } = useSearch({ from: "/sign-in" });
  const returnTo = return_to ?? "/";
  const options = useQuery(authOptionsQuery);

  let body: React.ReactNode;
  if (options.isPending) {
    body = <Skeleton className="h-24 w-full" />;
  } else if (options.isError) {
    body = (
      <p className="text-failing text-sm" role="alert">
        Could not load the sign-in options.
      </p>
    );
  } else {
    body = <SignInChoices options={options.data} returnTo={returnTo} />;
  }

  return (
    <main className="mx-auto flex max-w-sm flex-col gap-5 px-4 py-16">
      <Wordmark />
      <Card title="Sign in">
        <div className="flex flex-col gap-4">
          {error ? (
            <p
              className="text-failing flex items-start gap-2 text-sm"
              role="alert"
            >
              <CircleAlert
                aria-hidden="true"
                className="mt-0.5 size-4 shrink-0"
              />
              {REFUSALS[error]}
            </p>
          ) : null}
          {body}
        </div>
      </Card>
    </main>
  );
}
