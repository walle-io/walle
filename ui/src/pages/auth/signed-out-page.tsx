import { Link } from "@tanstack/react-router";
import { Wordmark } from "../../app/wordmark";
import { Card } from "../../components/ui/card";

/** Where sign-out lands, here or back from the identity provider. */
export function SignedOutPage() {
  return (
    <main className="mx-auto flex max-w-sm flex-col gap-5 px-4 py-16">
      <Wordmark />
      <Card title="Signed out">
        <div className="flex flex-col items-start gap-3">
          <p className="text-muted text-sm">You have signed out of walle.</p>
          <Link
            className="text-accent rounded-sm text-sm underline underline-offset-2"
            to="/sign-in"
          >
            Sign in again
          </Link>
        </div>
      </Card>
    </main>
  );
}
