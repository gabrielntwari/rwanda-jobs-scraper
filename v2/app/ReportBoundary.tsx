import { Component, ReactNode } from "react";
export default class ReportBoundary extends Component<
  { children: ReactNode },
  { failed: boolean }
> {
  state = { failed: false };
  static getDerivedStateFromError() {
    return { failed: true };
  }
  render() {
    return this.state.failed ? (
      <div role="alert" className="report-error">
        <h3>Charts couldn’t load</h3>
        <p>Refresh this report or return to the dashboard.</p>
        <button onClick={() => location.reload()}>Reload report</button>{" "}
        <a href="/admin">Admin dashboard</a>
      </div>
    ) : (
      this.props.children
    );
  }
}
