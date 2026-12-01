import { useEffect, type ReactNode } from "react";
import { useNavigate, useLocation } from "react-router-dom";
import { kalamDbLogoUrl } from "@/components/auth/AuthSplitLayout";
import { Spinner } from "@/components/ui/spinner";
import { documentNeedsSetup } from "@/lib/document-auth";
import { useAppDispatch, useAppSelector } from "@/store/hooks";
import { checkSetupStatus } from "@/store/setupSlice";

interface SetupGuardProps {
  children: ReactNode;
}

export default function SetupGuard({ children }: SetupGuardProps) {
  const dispatch = useAppDispatch();
  const navigate = useNavigate();
  const location = useLocation();
  const { needsSetup, isCheckingStatus } = useAppSelector((state) => state.setup);
  const fromDocument = documentNeedsSetup();
  const resolvedNeedsSetup = needsSetup ?? fromDocument;
  const checking = resolvedNeedsSetup === null && isCheckingStatus;

  // The HTML document already says whether this is first-run setup or login.
  // Ask the API only when that stamp is missing, such as the Vite dev server.
  useEffect(() => {
    if (fromDocument !== null) return;
    dispatch(checkSetupStatus());
  }, [dispatch, fromDocument]);

  // Redirect based on setup status
  useEffect(() => {
    if (checking) return;

    const isOnSetupPage = location.pathname === "/setup";

    if (resolvedNeedsSetup === true && !isOnSetupPage) {
      // Server needs setup, redirect to setup page
      navigate("/setup", { replace: true });
    } else if (resolvedNeedsSetup === false && isOnSetupPage) {
      // Server is already set up, redirect to login
      navigate("/login", { replace: true });
    }
  }, [resolvedNeedsSetup, checking, location.pathname, navigate]);

  // Show loading while checking status
  if (checking) {
    return (
      <div className="flex h-full min-h-full flex-col items-center justify-center bg-background">
        {/* The lockup is dark ink, so flip it to solid white on a dark canvas. */}
        <img src={kalamDbLogoUrl} alt="KalamDB" className="mb-4 h-10 w-auto dark:brightness-0 dark:invert" />
        <div className="flex items-center gap-2 text-muted-foreground">
          <Spinner className="size-5" />
          <span>Checking server status...</span>
        </div>
      </div>
    );
  }

  return <>{children}</>;
}
