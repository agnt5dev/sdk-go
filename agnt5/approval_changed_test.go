package agnt5

import (
	"fmt"
	"slices"
	"testing"
)

func (r *triedRun) approve(ctx *Context, prompt string) (bool, error) {
	return ctx.RequestApproval(prompt, nil)
}

// A worker can be lost after a try failed and before the run pauses, and then
// nothing says that the try used its approval. What the next try asks can be
// something else, which nobody has approved.
func TestAnApprovalIsNotForAnotherOneAfterALostWorker(t *testing.T) {
	for _, inside := range []bool{false, true} {
		t.Run(fmt.Sprintf("inner step=%t", inside), func(t *testing.T) {
			eachTriedRun(t, func(t *testing.T, start func(...string) *triedRun) {
				run, failed := start("approve", "reject"), false
				charge := func(ctx *Context, amount string) (string, error) {
					approved, err := run.approve(ctx, "Charge "+amount+"?")
					if err != nil || !approved {
						return "declined", err
					}
					if !failed {
						failed = true
						return "", errTry
					}
					run.log = append(run.log, "charged "+amount)
					return "", nil
				}
				lost := false
				err := run.finish(t, func(ctx *Context) error {
					_, err := run.tried(ctx, func(ctx *Context) (string, error) {
						amount := "10"
						if failed {
							if !lost {
								lost = true
								panic(workerCrash{})
							}
							amount = "1000"
						}
						if inside {
							return Step(ctx, "charge", func(ctx *Context) (string, error) { return charge(ctx, amount) })
						}
						return charge(ctx, amount)
					})
					return err
				})
				if err != nil {
					t.Fatal(err)
				}
				if !lost {
					t.Fatal("no worker was lost")
				}
				run.wantAsked(t, "Charge 10?", "Charge 1000?")
				run.want(t)
			})
		})
	}
}

// The same approval isn't asked twice, whether or not a worker was lost.
func TestAnApprovalOfTheSameThingIsKeptAfterALostWorker(t *testing.T) {
	eachTriedRun(t, func(t *testing.T, start func(...string) *triedRun) {
		run, tries := start("approve"), 0
		err := run.finish(t, func(ctx *Context) error {
			_, err := run.tried(ctx, func(ctx *Context) (string, error) {
				if approved, err := run.approve(ctx, "Charge 10?"); err != nil || !approved {
					return "declined", err
				}
				switch tries++; tries {
				case 1:
					return "", errTry
				case 2:
					panic(workerCrash{})
				}
				run.log = append(run.log, "charged 10")
				return "", nil
			})
			return err
		})
		if err != nil {
			t.Fatal(err)
		}
		run.wantAsked(t, "Charge 10?")
		run.want(t, "charged 10")
	})
}

// Nothing tells an approval whose text has a time from one for something else,
// so it is asked again each time the run goes on with another text. Once the
// text stays the same, its answer counts.
func TestAnApprovalWithAnotherTextAfterAResumeIsAskedAgain(t *testing.T) {
	eachTriedRun(t, func(t *testing.T, start func(...string) *triedRun) {
		run, dispatch := start("approve", "approve", "reject"), 0
		err := run.finish(t, func(ctx *Context) error {
			dispatch++
			_, err := run.tried(ctx, func(ctx *Context) (string, error) {
				approved, err := run.approve(ctx, fmt.Sprintf("Go on at 12:0%d?", min(dispatch, 3)))
				if err == nil && approved {
					run.log = append(run.log, "went on")
				}
				return "", err
			})
			return err
		})
		if err != nil {
			t.Fatal(err)
		}
		run.wantAsked(t, "Go on at 12:01?", "Go on at 12:02?", "Go on at 12:03?")
		if want := []string{"0", "1", "2"}; !slices.Equal(run.numbers, want) {
			t.Fatalf("numbers = %q, want %q", run.numbers, want)
		}
		run.want(t)
	})
}
