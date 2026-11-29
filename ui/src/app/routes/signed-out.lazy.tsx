import { createLazyRoute } from "@tanstack/react-router";
import { SignedOutPage } from "../../pages/auth/signed-out-page";

export const Route = createLazyRoute("/signed-out")({
  component: SignedOutPage,
});
